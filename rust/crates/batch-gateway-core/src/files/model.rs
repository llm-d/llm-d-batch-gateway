// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Transport-neutral types shared by the Files service, its catalog and its
//! byte store.

use std::{fmt, str::FromStr, time::Duration};

use bytes::Bytes;
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};

use crate::{
    files::contracts::{FilePurpose, InvalidField, UploadPurpose},
    ids::{RandomError, RandomSource, is_go_uuid, is_token, random_token},
    pagination::{Page, SortOrder},
};

/// A sendable stream of file chunks with an error type chosen by its owner.
pub type FileStream<E> = BoxStream<'static, Result<Bytes, E>>;

/// Prefix of every public file identifier.
const FILE_ID_PREFIX: &str = "file-";

/// Public file identifier: a native `file-` token or a preserved Go `file_` UUID.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct FileId(String);

impl FileId {
    /// Draw a fresh identifier from `random`.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] when the generator cannot supply bytes.
    pub fn generate(random: &dyn RandomSource) -> Result<Self, RandomError> {
        Ok(Self(format!("{FILE_ID_PREFIX}{}", random_token(random)?)))
    }

    /// The identifier as its wire string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for FileId {
    type Err = InvalidFileId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if valid_id(value) {
            Ok(Self(value.to_owned()))
        } else {
            Err(InvalidFileId)
        }
    }
}

impl TryFrom<String> for FileId {
    type Error = InvalidFileId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if valid_id(&value) {
            Ok(Self(value))
        } else {
            Err(InvalidFileId)
        }
    }
}

fn valid_id(value: &str) -> bool {
    value.strip_prefix(FILE_ID_PREFIX).is_some_and(is_token)
        || value.strip_prefix("file_").is_some_and(is_go_uuid)
}

impl From<FileId> for String {
    fn from(id: FileId) -> Self {
        id.0
    }
}

impl fmt::Display for FileId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A string is not a well-formed file identifier.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("malformed file identifier")]
pub struct InvalidFileId;

/// Lowest accepted expiration in seconds (one hour).
pub const MIN_EXPIRATION_SECONDS: u32 = 3_600;

/// Highest accepted expiration in seconds (thirty days), also the default for
/// `batch` uploads.
pub const MAX_EXPIRATION_SECONDS: u32 = 2_592_000;

/// Expiration measured from file creation, within 3600..=2592000 seconds.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct FileExpiration(u32);

impl FileExpiration {
    /// The longest expiration, thirty days.
    pub const MAX: Self = Self(MAX_EXPIRATION_SECONDS);

    /// Seconds after `created_at` when the file expires.
    #[must_use]
    pub const fn seconds(self) -> u32 {
        self.0
    }

    /// The expiration as a duration.
    #[must_use]
    pub fn as_duration(self) -> Duration {
        Duration::from_secs(u64::from(self.0))
    }
}

impl TryFrom<u32> for FileExpiration {
    type Error = InvalidField;

    fn try_from(seconds: u32) -> Result<Self, Self::Error> {
        if (MIN_EXPIRATION_SECONDS..=MAX_EXPIRATION_SECONDS).contains(&seconds) {
            Ok(Self(seconds))
        } else {
            Err(InvalidField::new(
                "expires_after[seconds]",
                format!("must be between {MIN_EXPIRATION_SECONDS} and {MAX_EXPIRATION_SECONDS}"),
            ))
        }
    }
}

impl From<FileExpiration> for u32 {
    fn from(expiration: FileExpiration) -> Self {
        expiration.0
    }
}

/// Ninety days, the default lifetime of uploads and batch output files.
pub const DEFAULT_FILE_LIFETIME_SECONDS: i64 = 90 * 24 * 60 * 60;

/// The lifetime a configured number of seconds describes: `None`, never
/// expiring, for zero or less.
#[must_use]
pub fn configured_lifetime(seconds: i64) -> Option<Duration> {
    u64::try_from(seconds)
        .ok()
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
}

/// Upload metadata supplied separately from the file bytes. These fields may
/// arrive after the file part and are consumed at completion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FileUploadMetadata {
    /// Intended purpose.
    pub purpose: UploadPurpose,
    /// Expiration from creation; `None` never expires.
    pub expires_after: Option<Duration>,
}

/// Metadata of a completed, client-visible file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileInfo {
    /// Public file identifier.
    pub id: FileId,
    /// Actual bytes persisted in the byte store.
    pub bytes: u64,
    /// Creation timestamp in seconds since the Unix epoch.
    pub created_at: i64,
    /// Expiration timestamp in seconds since the Unix epoch, if any.
    pub expires_at: Option<i64>,
    /// Original client filename.
    pub filename: String,
    /// Recorded purpose.
    pub purpose: FilePurpose,
}

/// List options for ready files, ordered by `(created_at, id)`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FileListQuery {
    /// Optional purpose filter, compared as an opaque string.
    pub purpose: Option<String>,
    /// Page size. The wire contract bounds it to 1..=10000.
    pub limit: u32,
    /// Direction of `(created_at, id)` ordering.
    pub order: SortOrder,
    /// File after which the page begins, resolved within the tenant.
    pub after: Option<FileId>,
}

/// One page of visible files.
pub type FilePage = Page<FileInfo>;

/// Folder holding every byte-store object of the files of `tenant`: `t-` and
/// the first 61 hex digits of SHA-256 over the tenant ID.
#[must_use]
pub fn tenant_folder(tenant: &str) -> String {
    let digest = openssl::sha::sha256(tenant.as_bytes());
    let mut folder = String::with_capacity(2 + 64);
    folder.push_str("t-");
    crate::ids::push_hex(&mut folder, &digest);
    folder.truncate(2 + 61);
    folder
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{
        files::model::{
            DEFAULT_FILE_LIFETIME_SECONDS, FileExpiration, FileId, InvalidFileId,
            configured_lifetime,
        },
        ids::OpensslRandom,
    };

    #[test]
    fn configured_lifetimes_of_zero_or_less_never_expire() {
        assert_eq!(configured_lifetime(0), None);
        assert_eq!(configured_lifetime(-1), None);
        assert_eq!(configured_lifetime(i64::MIN), None);
        assert_eq!(configured_lifetime(1), Some(Duration::from_secs(1)));
        assert_eq!(
            configured_lifetime(DEFAULT_FILE_LIFETIME_SECONDS),
            Some(Duration::from_secs(7_776_000))
        );
    }

    #[test]
    fn generated_file_ids_parse_back() {
        let id = FileId::generate(&OpensslRandom).unwrap();
        assert!(id.as_str().starts_with("file-"));
        assert_eq!(id.as_str().len(), 37);
        assert_eq!(id.as_str().parse::<FileId>().unwrap(), id);
        assert_ne!(FileId::generate(&OpensslRandom).unwrap(), id);
        assert_eq!(id.to_string(), id.as_str());
    }

    #[test]
    fn malformed_file_ids_are_rejected() {
        for bad in [
            "",
            "file-",
            "file_0123456789abcdef0123456789abcdef",
            "file-0123456789ABCDEF0123456789abcdef",
            "file-0123456789abcdef0123456789abcde",
            "file-0123456789abcdef0123456789abcdef0",
            "batch_0123456789abcdef0123456789abcdef",
            "file-00000000-0000-0000-0000-000000000000",
        ] {
            assert_eq!(bad.parse::<FileId>(), Err(InvalidFileId), "{bad}");
        }
    }

    #[test]
    fn file_ids_serialize_as_strings_and_validate_on_deserialize() {
        let id: FileId = "file-0123456789abcdef0123456789abcdef".parse().unwrap();
        let value = serde_json::to_value(&id).unwrap();
        assert_eq!(value, "file-0123456789abcdef0123456789abcdef");
        assert_eq!(serde_json::from_value::<FileId>(value).unwrap(), id);
        assert!(serde_json::from_value::<FileId>(serde_json::json!("file-x")).is_err());
    }

    #[test]
    fn expiration_bounds() {
        for (seconds, ok) in [
            (0, false),
            (3_599, false),
            (3_600, true),
            (2_592_000, true),
            (2_592_001, false),
        ] {
            assert_eq!(FileExpiration::try_from(seconds).is_ok(), ok, "{seconds}");
        }
        let expiration = FileExpiration::try_from(7_200).unwrap();
        assert_eq!(expiration.seconds(), 7_200);
        assert_eq!(expiration.as_duration().as_secs(), 7_200);
        assert_eq!(FileExpiration::MAX.seconds(), 2_592_000);
        assert_eq!(
            FileExpiration::try_from(1).unwrap_err().field,
            "expires_after[seconds]"
        );
        assert!(serde_json::from_value::<FileExpiration>(serde_json::json!(60)).is_err());
        assert_eq!(serde_json::to_value(expiration).unwrap(), 7_200);
    }
}
