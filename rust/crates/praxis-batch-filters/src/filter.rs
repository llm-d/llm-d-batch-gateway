//! [`BatchGatewayFilter`]: the praxis adapter over
//! [`batch_gateway_core::api`] for one API family.

use std::{borrow::Cow, sync::Arc, time::Duration};

use async_trait::async_trait;
use batch_gateway_core::{
    api::{
        response::ApiResponse,
        routes::{
            ApiFamily, MatchedRoute, Operation, RouteMatch, match_route, method_label,
            route_family, route_label,
        },
    },
    error::{ErrorResponse, ErrorType, HttpError},
    owner::StateOwner,
    trace_context::{TRACEPARENT, TRACESTATE, TraceContext},
};
use bytes::Bytes;
use http::{HeaderMap, header};
use praxis_filter::{
    AuthenticatedIdentity, BodyAccess, BodyMode, BodyRequirement, FilterAction, FilterError,
    HttpFilter, HttpFilterContext,
};
use tracing::Instrument as _;

use crate::{
    config::{FilterSettings, RequestLimits},
    identity::OwnerResolver,
    instrumentation::{RequestGuard, default_tenant_request},
    response::terminal,
    services::{FilterApi, Services, SharedServices},
    upload::BufferedForm,
};

/// Header carrying the request id.
const REQUEST_ID_HEADER: &str = "x-request-id";

/// A request of the filter's family counted as started in the request-head
/// phase, kept in the request extensions until it is answered.
struct StartedRequest(RequestGuard);

/// Serves the operations of one API family locally and passes every other
/// request to the rest of the chain.
///
/// A known path with an unsupported method is answered with 405. The owner
/// comes from the configured trusted tenant header. Request bodies are read
/// through praxis `StreamBuffer` pre-read, bounded by the listener body
/// ceiling and the filter's own limits. A request of the family counts as
/// started in the request-head phase, before its body is read, and as
/// finished once it is answered (see [`crate::response`]).
pub(crate) struct BatchGatewayFilter {
    /// The registered filter name.
    name: &'static str,
    /// The API family served.
    family: ApiFamily,
    /// Owner resolution.
    tenancy: OwnerResolver,
    /// Request limits.
    limits: RequestLimits,
    /// The services, shared with filters built from equal settings.
    services: Arc<Services>,
}

impl BatchGatewayFilter {
    /// Build the filter registered as `name` for `family` from a filter
    /// entry, sharing services through `shared`.
    pub(crate) fn new(
        name: &'static str,
        family: ApiFamily,
        settings: FilterSettings,
        shared: &SharedServices,
    ) -> Self {
        let services = shared.get(settings.services, settings.sealer, settings.batch_quota);
        Self {
            name,
            family,
            tenancy: settings.tenancy,
            limits: settings.limits,
            services,
        }
    }

    /// The largest request body this filter reads.
    const fn body_limit(&self) -> usize {
        match self.family {
            ApiFamily::Files => self.limits.upload_body_limit,
            ApiFamily::Batches => self.limits.max_json_body_bytes,
        }
    }

    /// Count the request as started if its path belongs to this filter's
    /// family.
    fn start(&self, ctx: &HttpFilterContext<'_>) -> Option<RequestGuard> {
        let path = ctx.request.uri.path();
        if route_family(path) != Some(self.family) {
            return None;
        }
        let route = route_label(path)?;
        Some(RequestGuard::start(
            method_label(ctx.request.method.as_str()),
            route,
        ))
    }

    /// Answer a request of this filter's family.
    async fn answer(&self, ctx: &HttpFilterContext<'_>, route: MatchedRoute<'_>) -> ApiResponse {
        let headers = header_pairs(&ctx.request.headers);
        let owner = match self
            .tenancy
            .resolve_with_source(&headers, ctx.extensions.get::<AuthenticatedIdentity>())
        {
            Ok((owner, false)) => owner,
            Ok((owner, true)) => {
                default_tenant_request();
                owner
            }
            Err(error) => return ApiResponse::error(error),
        };
        let api = match self.services.api().await {
            Ok(api) => api,
            Err(error) => {
                tracing::error!(filter = self.name, error = %error, "batch gateway services are unavailable");
                return unavailable();
            }
        };
        let trace = if route.operation == Operation::CreateBatch {
            trace_context(&ctx.extra_request_headers, &headers)
        } else {
            None
        };
        let request = Request {
            api,
            owner: &owner,
            route,
            query: ctx.request.uri.query(),
            headers: &headers,
            trace,
            content_type: ctx
                .request
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            body: ctx.buffered_request_body.as_ref(),
            limits: self.limits,
        };
        if route.operation == Operation::CreateFile {
            request.serve().await
        } else {
            within(self.limits.request_timeout, request.serve()).await
        }
    }
}

#[async_trait]
impl HttpFilter for BatchGatewayFilter {
    fn name(&self) -> &'static str {
        self.name
    }

    fn produces_terminal_response(&self) -> bool {
        true
    }

    fn request_body_access(&self) -> BodyAccess {
        BodyAccess::ReadOnly(BodyRequirement::Required)
    }

    fn request_body_mode(&self) -> BodyMode {
        BodyMode::StreamBuffer {
            max_bytes: Some(self.body_limit()),
        }
    }

    fn runs_request_head(&self) -> bool {
        true
    }

    fn repeats_request_head(&self) -> bool {
        true
    }

    async fn on_request_head(
        &self,
        ctx: &mut HttpFilterContext<'_>,
    ) -> Result<FilterAction, FilterError> {
        if let Some(request) = self.start(ctx) {
            ctx.extensions.insert(StartedRequest(request));
        }
        Ok(FilterAction::Continue)
    }

    async fn on_request(
        &self,
        ctx: &mut HttpFilterContext<'_>,
    ) -> Result<FilterAction, FilterError> {
        let path = ctx.request.uri.path();
        if route_family(path) != Some(self.family) {
            return Ok(FilterAction::Continue);
        }
        let started = ctx
            .extensions
            .remove::<StartedRequest>()
            .map(|StartedRequest(request)| request);
        let Some(request) = started.or_else(|| self.start(ctx)) else {
            return Ok(FilterAction::Continue);
        };
        let method = ctx.request.method.as_str();
        let route = match match_route(method, path) {
            RouteMatch::Matched(route) => route,
            RouteMatch::MethodNotAllowed { allow } => {
                return Ok(terminal(
                    ApiResponse::method_not_allowed(method, path, &allow),
                    request_id(ctx),
                    request,
                ));
            }
            RouteMatch::NotFound => return Ok(FilterAction::Continue),
        };
        let span = tracing::info_span!(
            "batch_gateway_request",
            filter = self.name,
            http.request.method = method,
            http.route = route.operation.path_template(),
        );
        let response = self.answer(ctx, route).instrument(span.clone()).await;
        tracing::debug!(parent: &span, status = response.status, "request answered");
        Ok(terminal(response, request_id(ctx), request))
    }
}

/// One matched request and what serving it needs.
struct Request<'a> {
    /// The operations.
    api: &'a Arc<FilterApi>,
    /// The resolved owner.
    owner: &'a StateOwner,
    /// The matched operation and path identifier.
    route: MatchedRoute<'a>,
    /// The raw query string.
    query: Option<&'a str>,
    /// Request headers as `(name, value)` pairs.
    headers: &'a [(&'a str, &'a [u8])],
    /// Trace context a created batch is stored with.
    trace: Option<TraceContext>,
    /// The `Content-Type` header, if it is visible ASCII.
    content_type: Option<&'a str>,
    /// The body read by praxis pre-read, if any.
    body: Option<&'a Bytes>,
    /// Request limits.
    limits: RequestLimits,
}

impl<'a> Request<'a> {
    /// Serve the matched operation.
    async fn serve(self) -> ApiResponse {
        let Self {
            api, owner, query, ..
        } = self;
        let id = self.route.raw_id.unwrap_or_default();
        match self.route.operation {
            Operation::ListFiles => api.list_files(owner, query).await,
            Operation::RetrieveFile => api.retrieve_file(owner, id).await,
            Operation::DeleteFile => api.delete_file(owner, id).await,
            Operation::DownloadFile => api.download_file(owner, id).await,
            Operation::ListBatches => api.list_batches(owner, query).await,
            Operation::RetrieveBatch => api.retrieve_batch(owner, id).await,
            Operation::CancelBatch => api.cancel_batch(owner, id).await,
            Operation::CreateBatch => match self.buffered_body(self.limits.max_json_body_bytes) {
                Ok(body) => {
                    api.create_batch(owner, body, self.headers, self.trace)
                        .await
                }
                Err(response) => response,
            },
            Operation::CreateFile => match self.buffered_body(self.limits.upload_body_limit) {
                Ok(body) => {
                    create_file(
                        Arc::clone(api),
                        owner.clone(),
                        self.content_type,
                        body.clone(),
                    )
                    .await
                }
                Err(response) => response,
            },
        }
    }

    /// The pre-read request body, if it fits `limit`.
    fn buffered_body(&self, limit: usize) -> Result<&'a Bytes, ApiResponse> {
        let Some(body) = self.body else {
            tracing::error!(
                "the request body was not buffered; place the filter in a top-level chain"
            );
            return Err(ApiResponse::internal_error());
        };
        if body.len() > limit {
            return Err(ApiResponse::payload_too_large(
                u64::try_from(limit).unwrap_or(u64::MAX),
            ));
        }
        Ok(body)
    }
}

/// Parse the buffered upload `body` and store it through the Files
/// service. The upload runs in its own task, so it completes or aborts its
/// session even if praxis drops the request.
async fn create_file(
    api: Arc<FilterApi>,
    owner: StateOwner,
    content_type: Option<&str>,
    body: Bytes,
) -> ApiResponse {
    let size_hint = u64::try_from(body.len()).ok();
    let form = match BufferedForm::new(content_type, body) {
        Ok(form) => form,
        Err(error) => return ApiResponse::error(error.to_http_error()),
    };
    let upload = tokio::spawn(
        async move { api.create_file(&owner, size_hint, form).await }.in_current_span(),
    );
    upload.await.unwrap_or_else(|error| {
        tracing::error!(error = %error, "upload task failed");
        ApiResponse::internal_error()
    })
}

/// The response of `serve`, or a 408 when it takes longer than `timeout`.
async fn within(timeout: Duration, serve: impl Future<Output = ApiResponse>) -> ApiResponse {
    tokio::time::timeout(timeout, serve)
        .await
        .unwrap_or_else(|_elapsed| ApiResponse::timed_out())
}

/// The request id: the one a praxis `request_id` filter earlier in the
/// chain adopted, else the request's own.
fn request_id<'a>(ctx: &'a HttpFilterContext<'_>) -> Option<&'a str> {
    ctx.extra_request_headers
        .iter()
        .rev()
        .find(|(name, _value)| name.eq_ignore_ascii_case(REQUEST_ID_HEADER))
        .map(|(_name, value)| value.as_str())
        .or_else(|| ctx.request_id())
}

/// The trace context a batch created by this request is stored with: the
/// hop context a praxis `trace_context` filter earlier in the chain queued
/// in `extra`, else the request's own valid `traceparent` and `tracestate`
/// in `headers`.
fn trace_context(
    extra: &[(Cow<'static, str>, String)],
    headers: &[(&str, &[u8])],
) -> Option<TraceContext> {
    let queued: Vec<(&str, &[u8])> = extra
        .iter()
        .filter(|(name, _value)| {
            name.eq_ignore_ascii_case(TRACEPARENT) || name.eq_ignore_ascii_case(TRACESTATE)
        })
        .map(|(name, value)| (name.as_ref(), value.as_bytes()))
        .collect();
    TraceContext::from_headers(&queued).or_else(|| TraceContext::from_headers(headers))
}

/// Request headers as `(name, value)` pairs.
fn header_pairs(headers: &HeaderMap) -> Vec<(&str, &[u8])> {
    headers
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_bytes()))
        .collect()
}

/// Answer while the services cannot be started: 503.
fn unavailable() -> ApiResponse {
    ApiResponse::error(HttpError {
        status: 503,
        body: ErrorResponse::new(
            "The Files and Batch API is temporarily unavailable.",
            ErrorType::ServerError,
            None,
            None,
        ),
    })
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use crate::filter::trace_context;

    const CLIENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const HOP: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-b7ad6b7169203331-01";

    fn queued(pairs: &[(&'static str, &str)]) -> Vec<(Cow<'static, str>, String)> {
        pairs
            .iter()
            .map(|(name, value)| (Cow::Borrowed(*name), (*value).to_owned()))
            .collect()
    }

    fn stored(extra: &[(Cow<'static, str>, String)], headers: &[(&str, &[u8])]) -> Option<String> {
        trace_context(extra, headers).map(|trace| {
            let state = trace
                .tracestate()
                .map(|state| format!(";{}", state.as_str()))
                .unwrap_or_default();
            format!("{}{state}", trace.traceparent())
        })
    }

    #[test]
    fn the_queued_hop_context_wins_over_the_inbound_one() {
        let inbound: &[(&str, &[u8])] = &[
            ("traceparent", CLIENT.as_bytes()),
            ("tracestate", b"client=1"),
        ];
        assert_eq!(
            stored(
                &queued(&[
                    ("x-request-id", "r"),
                    ("TraceParent", HOP),
                    ("tracestate", "hop=1")
                ]),
                inbound
            ),
            Some(format!("{HOP};hop=1"))
        );
        assert_eq!(
            stored(&queued(&[("traceparent", HOP)]), inbound),
            Some(HOP.to_owned()),
            "a tracestate the hop stripped is not taken from the request"
        );
        assert_eq!(
            stored(&queued(&[("x-request-id", "r")]), inbound),
            Some(format!("{CLIENT};client=1")),
            "without a trace_context filter the request's own context is stored"
        );
        assert_eq!(
            stored(&queued(&[("traceparent", "garbage")]), inbound),
            Some(format!("{CLIENT};client=1"))
        );
        assert_eq!(stored(&[], &[("traceparent", b"00-bad")]), None);
        assert_eq!(stored(&[], &[]), None);
    }
}
