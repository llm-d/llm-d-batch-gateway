//! Streaming [`FormSource`] over `on_request_body` chunks pushed from Envoy's
//! worker thread into a `tokio::sync::mpsc` channel, parsed incrementally by
//! `multer`.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use batch_gateway_core::api::upload::{FormError, FormPart, FormSource};
use bytes::Bytes;
use envoy_proxy_dynamic_modules_rust_sdk::EnvoyHttpFilterScheduler;
use futures::Stream;
use tokio::sync::mpsc;

use crate::filter::EVENT_UPLOAD_READY;

const INVALID_BOUNDARY: &str = "Invalid `boundary` for `multipart/form-data` request";

/// Parse the multipart boundary from a `Content-Type` header value.
pub(crate) fn parse_boundary(content_type: Option<&str>) -> Result<String, FormError> {
    content_type
        .and_then(|ct| multer::parse_boundary(ct).ok())
        .ok_or_else(|| FormError::Malformed(INVALID_BOUNDARY.to_owned()))
}

/// Stream adapter over an `mpsc::Receiver` of body chunks.
struct ChannelStream {
    rx: mpsc::Receiver<Result<Bytes, FormError>>,
    scheduler: Box<dyn EnvoyHttpFilterScheduler>,
}

impl Stream for ChannelStream {
    type Item = Result<Bytes, FormError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = self.rx.poll_recv(cx);
        if matches!(item, Poll::Ready(Some(_))) {
            self.scheduler.commit(EVENT_UPLOAD_READY);
        }
        item
    }
}

/// Incremental `multipart/form-data` form fed chunk-by-chunk from Envoy's
/// `on_request_body` callback.
pub(crate) struct StreamingForm {
    multipart: multer::Multipart<'static>,
}

impl StreamingForm {
    /// Create a streaming multipart parser from a validated `boundary` and
    /// chunk receiver `rx`.
    pub(crate) fn new(
        boundary: String,
        rx: mpsc::Receiver<Result<Bytes, FormError>>,
        scheduler: Box<dyn EnvoyHttpFilterScheduler>,
    ) -> Self {
        Self {
            multipart: multer::Multipart::new(ChannelStream { rx, scheduler }, boundary),
        }
    }
}

/// One field of a [`StreamingForm`].
pub(crate) struct StreamingPart {
    field: multer::Field<'static>,
}

impl FormSource for StreamingForm {
    type Part<'a> = StreamingPart;

    async fn next_part(&mut self) -> Result<Option<StreamingPart>, FormError> {
        self.multipart
            .next_field()
            .await
            .map(|field| field.map(|field| StreamingPart { field }))
            .map_err(|error| form_error(&error))
    }
}

impl FormPart for StreamingPart {
    fn name(&self) -> Option<&str> {
        self.field.name()
    }

    fn file_name(&self) -> Option<&str> {
        self.field.file_name()
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FormError> {
        self.field.chunk().await.map_err(|error| form_error(&error))
    }
}

fn form_error(error: &multer::Error) -> FormError {
    match error {
        multer::Error::StreamReadFailed(source) => {
            if let Some(form_err) = source.downcast_ref::<FormError>() {
                return form_err.clone();
            }
            FormError::Interrupted(source.to_string())
        }
        other => FormError::Malformed(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use envoy_proxy_dynamic_modules_rust_sdk::MockEnvoyHttpFilterScheduler;
    use futures::{FutureExt as _, StreamExt as _};

    #[test]
    fn consuming_a_chunk_schedules_the_next_upload_pump() {
        let (tx, rx) = mpsc::channel(1);
        let mut scheduler = MockEnvoyHttpFilterScheduler::new();
        scheduler
            .expect_commit()
            .times(1)
            .withf(|event| *event == EVENT_UPLOAD_READY)
            .return_const(());
        let mut stream = ChannelStream {
            rx,
            scheduler: Box::new(scheduler),
        };
        assert!(stream.next().now_or_never().is_none());
        tx.try_send(Ok(Bytes::from_static(b"chunk"))).unwrap();
        assert_eq!(
            stream.next().now_or_never().unwrap().unwrap().unwrap(),
            b"chunk"[..]
        );
        assert_eq!(tx.capacity(), 1);
        drop(tx);
        assert!(stream.next().now_or_never().unwrap().is_none());
    }
}
