//! A [`FileStore`] that reports each operation it performs to a
//! [`StoreObserver`], with the typed labels of
//! `file_storage_operations_total`. Recording is left to the observer, so
//! this module depends on no metrics library.

use async_trait::async_trait;
use bytes::Bytes;

use crate::files::{
    model::FileStream,
    store::{
        FileStore, FileStoreError, FileStoreWriter, StoreIdentity,
        object_store_adapter::{ObjectStoreFileStore, ObjectStoreFileWriter},
    },
};

/// The `operation` label of a byte store operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreOperation {
    /// An object write.
    Store,
    /// An object read, or a copy of an object.
    Retrieve,
    /// An object deletion.
    Delete,
}

impl StoreOperation {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Store => "store",
            Self::Retrieve => "retrieve",
            Self::Delete => "delete",
        }
    }
}

/// The `component` label of a byte store operation: the role performing it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreComponent {
    /// The `api` role.
    Apiserver,
    /// The `worker` role.
    Processor,
    /// The `gc` role.
    GarbageCollector,
}

impl StoreComponent {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Apiserver => "apiserver",
            Self::Processor => "processor",
            Self::GarbageCollector => "garbage-collector",
        }
    }
}

/// The `status` label of a byte store operation. The object store client
/// retries transient failures internally and does not report them, so there
/// is no status for a single retried attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreStatus {
    /// The operation succeeded.
    Success,
    /// The operation failed with a transient error after the client's
    /// retries.
    Exhausted,
}

impl StoreStatus {
    /// The label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Exhausted => "exhausted",
        }
    }

    /// The status of an operation that failed with `error` or succeeded, if
    /// it is reported: failures a retry could not get past are not.
    #[must_use]
    pub fn of(error: Option<&FileStoreError>) -> Option<Self> {
        match error {
            None => Some(Self::Success),
            Some(error) if error.is_transient() => Some(Self::Exhausted),
            Some(_) => None,
        }
    }
}

/// Records byte store operations, typically as a counter labeled with the
/// three values.
pub trait StoreObserver: Send + Sync {
    /// Record one operation by `component` that ended with `status`.
    fn file_storage(
        &self,
        operation: StoreOperation,
        component: StoreComponent,
        status: StoreStatus,
    );
}

/// Reports the operations `component` performs on the store it wraps. A
/// write counts once, when it finishes or first fails; an abort is not
/// counted.
#[derive(Clone, Debug)]
pub struct ObservedFileStore<O> {
    /// The store doing the work.
    inner: ObjectStoreFileStore,
    /// Where operations are reported.
    observer: O,
    /// The role using this store.
    component: StoreComponent,
}

impl<O> ObservedFileStore<O> {
    /// Report the operations `component` performs on `inner` to `observer`.
    #[must_use]
    pub const fn new(inner: ObjectStoreFileStore, observer: O, component: StoreComponent) -> Self {
        Self {
            inner,
            observer,
            component,
        }
    }
}

/// Report `operation` by `component`, which failed with `error` or
/// succeeded.
fn report(
    observer: &dyn StoreObserver,
    operation: StoreOperation,
    component: StoreComponent,
    error: Option<&FileStoreError>,
) {
    if let Some(status) = StoreStatus::of(error) {
        observer.file_storage(operation, component, status);
    }
}

#[async_trait]
impl<O: StoreObserver + Clone + 'static> FileStore for ObservedFileStore<O> {
    async fn reap_staging(&self) -> Result<u64, FileStoreError> {
        self.inner.reap_staging().await
    }

    fn identity(&self) -> &StoreIdentity {
        self.inner.identity()
    }

    async fn begin_write(
        &self,
        key: &str,
        reserved_bytes: u64,
    ) -> Result<Box<dyn FileStoreWriter>, FileStoreError> {
        match self.inner.begin_write_concrete(key, reserved_bytes) {
            Ok(inner) => Ok(Box::new(ObservedWriter {
                inner,
                observer: self.observer.clone(),
                component: self.component,
                reported: false,
            })),
            Err(error) => {
                report(
                    &self.observer,
                    StoreOperation::Store,
                    self.component,
                    Some(&error),
                );
                Err(error)
            }
        }
    }

    async fn read(&self, key: &str) -> Result<FileStream<FileStoreError>, FileStoreError> {
        let result = self.inner.read(key).await;
        report(
            &self.observer,
            StoreOperation::Retrieve,
            self.component,
            result.as_ref().err(),
        );
        result
    }

    async fn copy(&self, from: &str, to: &str) -> Result<(), FileStoreError> {
        let result = self.inner.copy(from, to).await;
        report(
            &self.observer,
            StoreOperation::Retrieve,
            self.component,
            result.as_ref().err(),
        );
        result
    }

    async fn delete(&self, key: &str) -> Result<(), FileStoreError> {
        let result = self.inner.delete(key).await;
        report(
            &self.observer,
            StoreOperation::Delete,
            self.component,
            result.as_ref().err(),
        );
        result
    }
}

/// A writer that reports its commit as one store operation.
struct ObservedWriter<O> {
    /// The writer doing the work.
    inner: ObjectStoreFileWriter,
    /// Where the operation is reported.
    observer: O,
    /// The role writing.
    component: StoreComponent,
    /// Whether this writer has already reported an outcome.
    reported: bool,
}

#[async_trait]
impl<O: StoreObserver> FileStoreWriter for ObservedWriter<O> {
    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), FileStoreError> {
        let result = self.inner.write_chunk_inner(chunk).await;
        if let Err(error) = &result
            && !self.reported
        {
            self.reported = true;
            report(
                &self.observer,
                StoreOperation::Store,
                self.component,
                Some(error),
            );
        }
        result
    }

    async fn finish(self: Box<Self>) -> Result<u64, FileStoreError> {
        let Self {
            inner,
            observer,
            component,
            reported,
        } = *self;
        let result = inner.finish_inner().await;
        if !reported {
            report(
                &observer,
                StoreOperation::Store,
                component,
                result.as_ref().err(),
            );
        }
        result
    }

    async fn abort(self: Box<Self>) -> Result<(), FileStoreError> {
        self.inner.abort_inner().await
    }
}

#[cfg(test)]
mod tests {
    use crate::files::store::{
        FileStoreError,
        observed::{StoreComponent, StoreOperation, StoreStatus},
    };

    #[test]
    fn only_transient_failures_are_reported_as_exhausted() {
        assert_eq!(StoreStatus::of(None), Some(StoreStatus::Success));
        for permanent in [
            FileStoreError::UploadTooLarge,
            FileStoreError::NotFound,
            FileStoreError::InvalidKey,
            FileStoreError::ObjectStore(object_store::Error::NotFound {
                path: "k".to_owned(),
                source: "gone".into(),
            }),
            FileStoreError::ObjectStore(object_store::Error::AlreadyExists {
                path: "k".to_owned(),
                source: "there".into(),
            }),
            FileStoreError::ObjectStore(object_store::Error::Precondition {
                path: "k".to_owned(),
                source: "etag".into(),
            }),
            FileStoreError::ObjectStore(object_store::Error::NotModified {
                path: "k".to_owned(),
                source: "same".into(),
            }),
            FileStoreError::ObjectStore(object_store::Error::InvalidPath {
                source: object_store::path::Error::EmptySegment {
                    path: "a//b".to_owned(),
                },
            }),
        ] {
            assert!(!permanent.is_transient(), "{permanent:?}");
            assert_eq!(StoreStatus::of(Some(&permanent)), None, "{permanent:?}");
        }
        for transient in [
            FileStoreError::Io(std::io::Error::other("reset")),
            FileStoreError::ObjectStore(object_store::Error::Generic {
                store: "S3",
                source: "503".into(),
            }),
        ] {
            assert!(transient.is_transient(), "{transient:?}");
            assert_eq!(
                StoreStatus::of(Some(&transient)),
                Some(StoreStatus::Exhausted),
                "{transient:?}"
            );
        }
    }

    #[test]
    fn label_values_are_stable() {
        assert_eq!(
            [
                StoreOperation::Store,
                StoreOperation::Retrieve,
                StoreOperation::Delete
            ]
            .map(StoreOperation::as_str),
            ["store", "retrieve", "delete"]
        );
        assert_eq!(
            [
                StoreComponent::Apiserver,
                StoreComponent::Processor,
                StoreComponent::GarbageCollector
            ]
            .map(StoreComponent::as_str),
            ["apiserver", "processor", "garbage-collector"]
        );
        assert_eq!(
            [StoreStatus::Success, StoreStatus::Exhausted].map(StoreStatus::as_str),
            ["success", "exhausted"]
        );
    }
}
