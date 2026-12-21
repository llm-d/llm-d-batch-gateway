//! Media references in the bodies of the endpoints llm-d-async rewrites into
//! multipart uploads: the checks of an input line, and the rewrite of a
//! signed GCS URL into the field the `gcs_file_multipart` transform reads.

use std::{borrow::Cow, collections::BTreeMap};

use batch_gateway_core::{
    api::query::{decode_path_segment, decode_query_component},
    batches::endpoint::Endpoint,
    files::model::tenant_folder,
};
use serde_json::value::RawValue;

use crate::{codes::excerpt, worker::FilesBucket};

/// Metadata key naming the provider whose llm-d-async transform handles a
/// request.
pub(crate) const PROVIDER_METADATA_KEY: &str = "provider";

/// The body field clients put audio in.
const FILE: &str = "file";

/// The body field llm-d-async reads a signed GCS URL from.
const GCS_URI: &str = "gcs_uri";

/// Inline audio, which cannot accompany a signed GCS URL.
const FILE_BASE64: &str = "file_base64";

/// Fields inference servers may read another media source from.
const OTHER_SOURCES: [&str; 4] = ["url", "url[]", "mask_image", "reference_image"];

/// Most bytes in a signed URL.
const MAX_URL_BYTES: usize = 16 << 10;

/// Longest lifetime of a V4 signed URL: seven days.
const MAX_EXPIRES_SECONDS: i64 = 604_800;

/// How far in the future a signing date may be.
const ACTIVATION_SKEW_SECONDS: i64 = 900;

/// The fields of a media request body.
type Fields<'a> = BTreeMap<String, &'a RawValue>;

/// What a media endpoint takes as input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MediaKind {
    /// Transcriptions and translations: one audio file.
    Audio,
    /// Image edits: a list of images.
    ImageEdit,
}

/// The kind of `endpoint`, matched by suffix as the llm-d-async transforms
/// do; `None` when it takes no media.
fn media_kind(endpoint: &Endpoint) -> Option<MediaKind> {
    let path = endpoint.as_str();
    if path.ends_with("/v1/audio/transcriptions") || path.ends_with("/v1/audio/translations") {
        Some(MediaKind::Audio)
    } else if path.ends_with("/v1/images/edits") {
        Some(MediaKind::ImageEdit)
    } else {
        None
    }
}

/// A media line is invalid. No message quotes a signed URL, which grants
/// access to its object.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum MediaError {
    /// The body is not an object.
    #[error("body must be a JSON object")]
    Body,
    /// `file` is missing or not a string.
    #[error("body.file must be an s3:// reference, a base64 data: URL or a signed GCS URL")]
    File,
    /// `images` is missing, empty or not a list of objects.
    #[error("body.images must be a non-empty list of {{\"image_url\": ...}}")]
    Images,
    /// An image has no `image_url` string.
    #[error("body.images[{0}].image_url must be a string; file_id is not supported")]
    ImageUrl(usize),
    /// A field is spelled in a case another reader may still accept.
    #[error("body field `{found}` must be spelled {expected}")]
    Spelling {
        /// The field as sent.
        found: String,
        /// The accepted spelling.
        expected: &'static str,
    },
    /// The field is another media source, or is set by the gateway.
    #[error("body.{0} is not accepted")]
    Field(&'static str),
    /// `file_base64` accompanies a signed URL.
    #[error("body.file_base64 is not supported with a signed GCS URL in body.file")]
    FileBase64,
    /// `response_format` asks for a format batch output cannot hold.
    #[error("body.response_format must be one of {0}")]
    ResponseFormat(&'static str),
    /// A reference is unusable.
    #[error("body.{field}: {reason}")]
    Reference {
        /// The field holding the reference.
        field: String,
        /// Why.
        reason: ReferenceError,
    },
    /// A signed URL is unusable.
    #[error("body.file: {0}")]
    SignedUrl(#[from] SignedUrlError),
    /// The route has no provider.
    #[error("the model's route has no provider for signed GCS URLs in body.file")]
    NoProvider,
}

/// An `s3://` reference or `data:` URL is unusable.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum ReferenceError {
    /// Neither form.
    #[error("must be an s3:// reference or a {0} URL")]
    Scheme(&'static str),
    /// No bucket or no key.
    #[error("`{0}` is not an s3://bucket/key reference")]
    NotAnObject(String),
    /// The key has a `.` or `..` segment.
    #[error("`{0}` has a relative path segment")]
    RelativeSegment(String),
    /// The key is in the files bucket but not in the tenant's folder.
    #[error("`{0}` is outside this tenant's files")]
    OtherTenant(String),
    /// Not `data:[<media type>];base64,<data>`.
    #[error("the data URL must be data:[<media type>];base64,<data>")]
    DataUrl,
    /// The data is not padded standard base64.
    #[error("the data URL has invalid base64")]
    Base64,
}

/// A signed GCS URL is unusable.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum SignedUrlError {
    /// Longer than [`MAX_URL_BYTES`].
    #[error("the URL is longer than {MAX_URL_BYTES} bytes")]
    TooLong,
    /// Not an `https` URL of an object.
    #[error("must be an https URL naming a GCS bucket and object")]
    NotAnObject,
    /// The host is not allowed.
    #[error("the URL's host is not in worker.dispatch.gcs_signed_url_hosts")]
    Host,
    /// The V4 signature parameters are missing, repeated or malformed.
    #[error("the URL is not a signed GCS V4 URL")]
    Signature,
    /// The signing date lies in the future.
    #[error("the signed URL is not active yet")]
    NotActive,
    /// The URL lapses before the batch does.
    #[error(
        "the signed URL expires before the batch deadline; sign it to cover created_at + completion_window"
    )]
    Expired,
}

/// The media rules of one batch.
#[derive(Debug)]
pub(crate) struct MediaRules<'a> {
    /// What the batch endpoint takes.
    kind: MediaKind,
    /// The files bucket and the key prefix of the batch tenant in it.
    folder: Option<(&'a str, String)>,
    /// Hosts signed URLs may name.
    hosts: &'a [String],
}

impl<'a> MediaRules<'a> {
    /// The rules of a batch of `tenant` for `endpoint`; `None` when the
    /// endpoint takes no media.
    pub(crate) fn new(
        endpoint: &Endpoint,
        tenant: &str,
        files: Option<&'a FilesBucket>,
        hosts: &'a [String],
    ) -> Option<Self> {
        let kind = media_kind(endpoint)?;
        let folder = files.map(|files| {
            let folder = tenant_folder(tenant);
            let prefix = match &files.prefix {
                Some(prefix) => format!("{prefix}/{folder}/"),
                None => format!("{folder}/"),
            };
            (files.bucket.as_str(), prefix)
        });
        Some(Self {
            kind,
            folder,
            hosts,
        })
    }

    /// Check the media of `body` at `now`, in Unix seconds. `routed` is
    /// false when the line's model has no route; its signed URL is then left
    /// unchecked, since dispatch fails the line for its model.
    pub(crate) fn check(&self, body: &RawValue, routed: bool, now: i64) -> Result<(), MediaError> {
        let fields: Fields<'_> =
            serde_json::from_str(body.get()).map_err(|_invalid| MediaError::Body)?;
        match self.kind {
            MediaKind::Audio => self.check_audio(&fields, routed, now),
            MediaKind::ImageEdit => self.check_image_edit(&fields),
        }
    }

    /// Check a transcription or translation.
    fn check_audio(&self, fields: &Fields<'_>, routed: bool, now: i64) -> Result<(), MediaError> {
        for name in fields.keys() {
            if name.eq_ignore_ascii_case(GCS_URI) {
                return Err(MediaError::Field(GCS_URI));
            }
        }
        spelled(fields, FILE_BASE64)?;
        refuse_other_sources(fields)?;
        let reference = fields
            .get(FILE)
            .and_then(|raw| string(raw))
            .ok_or(MediaError::File)?;
        if reference.starts_with("https://") {
            if fields
                .get(FILE_BASE64)
                .is_some_and(|raw| string(raw).as_deref() != Some(""))
            {
                return Err(MediaError::FileBase64);
            }
            if routed {
                SignedUrl::parse(&reference, self.hosts)?.check_active(now)?;
            }
        } else {
            self.check_reference(&reference, "data:")
                .map_err(|reason| MediaError::Reference {
                    field: FILE.to_owned(),
                    reason,
                })?;
        }
        response_format(fields, &["json", "verbose_json"], "json, verbose_json")
    }

    /// Check an image edit.
    fn check_image_edit(&self, fields: &Fields<'_>) -> Result<(), MediaError> {
        let images: Vec<Fields<'_>> = fields
            .get("images")
            .and_then(|raw| serde_json::from_str(raw.get()).ok())
            .filter(|images: &Vec<_>| !images.is_empty())
            .ok_or(MediaError::Images)?;
        for (index, image) in images.iter().enumerate() {
            spelled(image, "image_url")?;
            let reference = image
                .get("image_url")
                .and_then(|raw| string(raw))
                .ok_or(MediaError::ImageUrl(index))?;
            self.check_reference(&reference, "data:image/")
                .map_err(|reason| MediaError::Reference {
                    field: format!("images[{index}].image_url"),
                    reason,
                })?;
        }
        refuse_other_sources(fields)?;
        response_format(fields, &["b64_json"], "b64_json")
    }

    /// Check an `s3://` reference, or a data URL starting with
    /// `data_prefix`. llm-d-async reads references with its own storage
    /// credentials, so one into the files bucket, which holds every tenant,
    /// must stay in the batch tenant's folder.
    fn check_reference(
        &self,
        reference: &str,
        data_prefix: &'static str,
    ) -> Result<(), ReferenceError> {
        if reference.starts_with(data_prefix) {
            return check_data_url(reference);
        }
        let object = reference
            .strip_prefix("s3://")
            .ok_or(ReferenceError::Scheme(data_prefix))?;
        let quoted = || excerpt(reference).into_owned();
        let (bucket, key) = object
            .split_once('/')
            .filter(|(bucket, key)| !bucket.is_empty() && !key.is_empty())
            .ok_or_else(|| ReferenceError::NotAnObject(quoted()))?;
        if key
            .split(['/', '\\'])
            .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(ReferenceError::RelativeSegment(quoted()));
        }
        match &self.folder {
            Some((files, folder)) if *files == bucket && !key.starts_with(folder.as_str()) => {
                Err(ReferenceError::OtherTenant(quoted()))
            }
            _ => Ok(()),
        }
    }
}

/// `body` with the signed GCS URL of `file` moved to `gcs_uri`; `None` when
/// the endpoint takes no audio or `file` holds no `https` URL. The URL must
/// outlive `deadline`, in Unix seconds.
pub(crate) fn rewrite_signed_url(
    endpoint: &Endpoint,
    body: &RawValue,
    has_provider: bool,
    hosts: &[String],
    deadline: i64,
) -> Result<Option<Box<RawValue>>, MediaError> {
    if media_kind(endpoint) != Some(MediaKind::Audio) {
        return Ok(None);
    }
    let mut fields: Fields<'_> =
        serde_json::from_str(body.get()).map_err(|_invalid| MediaError::Body)?;
    let Some(url) = fields
        .get(FILE)
        .and_then(|raw| string(raw))
        .filter(|url| url.starts_with("https://"))
    else {
        return Ok(None);
    };
    if !has_provider {
        return Err(MediaError::NoProvider);
    }
    SignedUrl::parse(&url, hosts)?.check_outlives(deadline)?;
    if let Some(raw) = fields.remove(FILE) {
        fields.insert(GCS_URI.to_owned(), raw);
    }
    serde_json::value::to_raw_value(&fields)
        .map(Some)
        .map_err(|_unwritable| MediaError::Body)
}

/// The JSON string `raw`, if it is one.
fn string(raw: &RawValue) -> Option<Cow<'_, str>> {
    serde_json::from_str(raw.get()).ok()
}

/// Refuse any other casing of `expected`.
fn spelled(fields: &Fields<'_>, expected: &'static str) -> Result<(), MediaError> {
    match fields
        .keys()
        .find(|name| *name != expected && name.eq_ignore_ascii_case(expected))
    {
        Some(found) => Err(MediaError::Spelling {
            found: found.clone(),
            expected,
        }),
        None => Ok(()),
    }
}

/// Refuse `mask`, unless null, and every field of [`OTHER_SOURCES`].
fn refuse_other_sources(fields: &Fields<'_>) -> Result<(), MediaError> {
    if fields.get("mask").is_some_and(|raw| raw.get() != "null") {
        return Err(MediaError::Field("mask"));
    }
    OTHER_SOURCES
        .into_iter()
        .find(|name| fields.contains_key(*name))
        .map_or(Ok(()), |name| Err(MediaError::Field(name)))
}

/// Accept an absent or null `response_format`, or one of `allowed`, listed
/// in `names`.
fn response_format(
    fields: &Fields<'_>,
    allowed: &[&str],
    names: &'static str,
) -> Result<(), MediaError> {
    let accepted = fields.get("response_format").is_none_or(|raw| {
        raw.get() == "null"
            || string(raw).is_some_and(|format| allowed.iter().any(|name| *name == format))
    });
    if accepted {
        Ok(())
    } else {
        Err(MediaError::ResponseFormat(names))
    }
}

/// Check `data:[<media type>];base64,<data>`.
fn check_data_url(url: &str) -> Result<(), ReferenceError> {
    let (media_type, data) = url
        .strip_prefix("data:")
        .and_then(|rest| rest.split_once(','))
        .and_then(|(meta, data)| Some((meta.strip_suffix(";base64")?, data)))
        .ok_or(ReferenceError::DataUrl)?;
    if !media_type.is_empty() && !is_media_type(media_type) {
        return Err(ReferenceError::DataUrl);
    }
    let (mut length, mut padding) = (0_usize, 0_usize);
    for byte in data.bytes() {
        match byte {
            b'\r' | b'\n' => continue,
            b'=' => padding = padding.saturating_add(1),
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/' if padding == 0 => {}
            _ => return Err(ReferenceError::Base64),
        }
        length = length.saturating_add(1);
    }
    if length.is_multiple_of(4) && padding <= 2 {
        Ok(())
    } else {
        Err(ReferenceError::Base64)
    }
}

/// Whether `value` is `type/subtype` with optional `;name=value` parameters.
fn is_media_type(value: &str) -> bool {
    let token = |text: &str| {
        !text.is_empty()
            && text
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
    };
    let mut parts = value.split(';');
    parts
        .next()
        .and_then(|essence| essence.trim().split_once('/'))
        .is_some_and(|(kind, subtype)| token(kind) && token(subtype))
        && parts.all(|parameter| {
            parameter
                .trim()
                .split_once('=')
                .is_some_and(|(name, value)| {
                    let unquoted = value
                        .strip_prefix('"')
                        .and_then(|value| value.strip_suffix('"'))
                        .unwrap_or(value);
                    token(name) && token(unquoted)
                })
        })
}

/// When a well-formed signed GCS V4 URL is usable, in Unix seconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SignedUrl {
    /// The signing date.
    active_at: i64,
    /// The end of its lifetime.
    expires_at: i64,
}

impl SignedUrl {
    /// Parse `url`, whose host must be one of `hosts`. Accepts a subset of
    /// what URL parsers do: no user, port, fragment or character that must
    /// be escaped, so every reader sees the same host.
    fn parse(url: &str, hosts: &[String]) -> Result<Self, SignedUrlError> {
        if url.len() > MAX_URL_BYTES {
            return Err(SignedUrlError::TooLong);
        }
        if !url
            .bytes()
            .all(|b| b.is_ascii_graphic() && !b"\"#<>\\^`{|}".contains(&b))
        {
            return Err(SignedUrlError::NotAnObject);
        }
        let (address, query) = url
            .strip_prefix("https://")
            .and_then(|rest| rest.split_once('?'))
            .ok_or(SignedUrlError::NotAnObject)?;
        let (host, path) = address.split_once('/').ok_or(SignedUrlError::NotAnObject)?;
        if !hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
        {
            return Err(SignedUrlError::Host);
        }
        let path = decode_path_segment(path).map_err(|_malformed| SignedUrlError::NotAnObject)?;
        let names_object = if host
            .to_ascii_lowercase()
            .ends_with(".storage.googleapis.com")
        {
            !path.is_empty()
        } else {
            path.split_once('/')
                .is_some_and(|(bucket, object)| !bucket.is_empty() && !object.is_empty())
        };
        if !names_object {
            return Err(SignedUrlError::NotAnObject);
        }
        Self::from_query(query).ok_or(SignedUrlError::Signature)
    }

    /// The lifetime in the V4 parameters of `query`, or `None` when one is
    /// missing, repeated or malformed.
    fn from_query(query: &str) -> Option<Self> {
        if query.contains(';') {
            return None;
        }
        let parameters = query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
                Some((
                    decode_query_component(name).ok()?,
                    decode_query_component(value).ok()?,
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let single = |name: &str| {
            let mut values = parameters
                .iter()
                .filter(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str());
            values
                .next()
                .filter(|value| !value.is_empty() && values.next().is_none())
        };
        single("X-Goog-Credential")?;
        single("X-Goog-SignedHeaders")?;
        let signature = single("X-Goog-Signature")?;
        let sized = match single("X-Goog-Algorithm")? {
            "GOOG4-RSA-SHA256" => signature.len().is_multiple_of(2),
            "GOOG4-HMAC-SHA256" => signature.len() == 64,
            _ => false,
        };
        if !sized || !signature.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let active_at = parse_basic_date(single("X-Goog-Date")?)?;
        let lifetime = digits(single("X-Goog-Expires")?)
            .filter(|seconds| (1..=MAX_EXPIRES_SECONDS).contains(seconds))?;
        Some(Self {
            active_at,
            expires_at: active_at.checked_add(lifetime)?,
        })
    }

    /// Check that the URL may be used at `now`, allowing for clock skew.
    const fn check_active(self, now: i64) -> Result<(), SignedUrlError> {
        if self.active_at > now.saturating_add(ACTIVATION_SKEW_SECONDS) {
            Err(SignedUrlError::NotActive)
        } else {
            Ok(())
        }
    }

    /// Check that the URL is still valid at `deadline`.
    const fn check_outlives(self, deadline: i64) -> Result<(), SignedUrlError> {
        if self.expires_at > deadline {
            Ok(())
        } else {
            Err(SignedUrlError::Expired)
        }
    }
}

/// The number `text` spells in ASCII digits alone.
fn digits(text: &str) -> Option<i64> {
    text.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| text.parse().ok())
        .flatten()
}

/// Unix seconds of `YYYYMMDDTHHMMSSZ`.
fn parse_basic_date(text: &str) -> Option<i64> {
    if text.len() != 16 || text.get(8..9) != Some("T") || text.get(15..) != Some("Z") {
        return None;
    }
    let field = |from: usize, to: usize| text.get(from..to).and_then(digits);
    let (year, month, day) = (field(0, 4)?, field(4, 6)?, field(6, 8)?);
    let (hour, minute, second) = (field(9, 11)?, field(11, 13)?, field(13, 15)?);
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let month_days = match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        1..=12 => 31,
        _ => return None,
    };
    if !(1..=month_days).contains(&day) || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let (shifted_year, shifted_month) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let days = 365 * shifted_year + shifted_year.div_euclid(4) - shifted_year.div_euclid(100)
        + shifted_year.div_euclid(400)
        + (153 * shifted_month + 2) / 5
        + day
        - 719_469;
    Some(((days * 24 + hour) * 60 + minute) * 60 + second)
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::{batches::endpoint::Endpoint, files::model::tenant_folder};
    use serde_json::value::RawValue;

    use crate::{
        media::{
            MAX_URL_BYTES, MediaError, MediaRules, SignedUrl, SignedUrlError, parse_basic_date,
            rewrite_signed_url,
        },
        worker::FilesBucket,
    };

    const TRANSCRIBE: &str = "/v1/audio/transcriptions";
    const EDIT: &str = "/v1/images/edits";
    /// 2026-12-21T00:00:00Z.
    const SIGNED_AT: i64 = 1_797_811_200;

    fn hosts() -> Vec<String> {
        vec![
            "storage.googleapis.com".to_owned(),
            "bkt.storage.googleapis.com".to_owned(),
        ]
    }

    fn raw(body: &str) -> Box<RawValue> {
        RawValue::from_string(body.to_owned()).unwrap()
    }

    fn query() -> String {
        format!(
            "X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=sa%2F20261221%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20261221T000000Z&X-Goog-Expires=3600&X-Goog-SignedHeaders=host&X-Goog-Signature={}",
            "ab".repeat(256)
        )
    }

    fn signed() -> String {
        format!("https://storage.googleapis.com/bkt/a.wav?{}", query())
    }

    fn check_in(files: Option<&FilesBucket>, endpoint: &str, body: &str) -> Result<(), MediaError> {
        let endpoint: Endpoint = endpoint.parse().unwrap();
        MediaRules::new(&endpoint, "mine", files, &hosts())
            .unwrap()
            .check(&raw(body), true, SIGNED_AT)
    }

    fn check(endpoint: &str, fields: &str) -> Result<(), MediaError> {
        let files = FilesBucket {
            bucket: "files".to_owned(),
            prefix: Some("pfx".to_owned()),
        };
        let (mine, other) = (tenant_folder("mine"), tenant_folder("other"));
        let fields = fields.replace("{mine}", &mine).replace("{other}", &other);
        check_in(
            Some(&files),
            endpoint,
            &format!(r#"{{"model":"m",{fields}}}"#),
        )
    }

    #[test]
    fn accepted_media() {
        let long = format!(
            r#""file":"data:audio/wav;base64,{}QQ==""#,
            "QUJD".repeat(600)
        );
        let signed_file = format!(r#""file":"{}""#, signed());
        for (endpoint, fields) in [
            (TRANSCRIBE, r#""file":"s3://files/pfx/{mine}/a.wav""#),
            ("/v1/audio/translations", r#""file":"s3://media/a.wav""#),
            (
                "/api/v1/audio/transcriptions",
                r#""file":"s3://files/pfx/{mine}/a.wav""#,
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/pfx/{mine}/.hidden/my..clip.v2.wav""#,
            ),
            (TRANSCRIBE, r#""file":"s3://media/.../a.wav""#),
            (TRANSCRIBE, r#""file":"data:audio/wav;base64,UklGRg==""#),
            (TRANSCRIBE, r#""file":"data:;base64,UklGRg==""#),
            (
                TRANSCRIBE,
                r#""file":"data:audio/webm;codecs=opus;base64,UklG\r\nRg==""#,
            ),
            (TRANSCRIBE, &long),
            (TRANSCRIBE, &signed_file),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","file_base64":"QUJD""#,
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","mask":null,"response_format":null"#,
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","response_format":"verbose_json""#,
            ),
            (
                EDIT,
                r#""images":[{"image_url":"s3://files/pfx/{mine}/a.png"},{"image_url":"data:image/png;base64,iVBORw=="}],"mask":null,"response_format":"b64_json""#,
            ),
        ] {
            assert_eq!(check(endpoint, fields), Ok(()), "{endpoint} {fields}");
        }
    }

    #[test]
    fn refused_media() {
        let with_url = |field: &str| format!(r#""file":"{}",{field}"#, signed());
        let chunk = format!(
            r#""file":"data:audio/wav;base64,{}QQ==QUJD""#,
            "A".repeat(1_020)
        );
        for (endpoint, fields, message) in [
            (
                TRANSCRIBE,
                r#""file":"s3://files/pfx/{other}/a.wav""#,
                "outside this tenant's files",
            ),
            (
                "/v1/audio/translations",
                r#""file":"s3://files/pfx/{other}/a.wav""#,
                "outside this tenant's files",
            ),
            (
                "/api/v1/audio/transcriptions",
                r#""file":"s3://files/pfx/{other}/a.wav""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/a.wav""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/{mine}/a.wav""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/pfx/{mine}-not/a.wav""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/batch-results/b/input""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"\u00733://files/pfx/{other}/a.wav""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/pfx/{mine}/a.wav","file":"s3://files/pfx/{other}/a.wav""#,
                "outside this tenant's files",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/pfx/{mine}/../{other}/a.wav""#,
                "relative path segment",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files/pfx/{mine}/..\\{other}\\a.wav""#,
                "relative path segment",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/./a.wav""#,
                "relative path segment",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://files""#,
                "not an s3://bucket/key reference",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/""#,
                "not an s3://bucket/key reference",
            ),
            (
                TRANSCRIBE,
                r#""file":"http://169.254.169.254/latest/""#,
                "must be an s3:// reference",
            ),
            (
                TRANSCRIBE,
                r#""file":"file:///etc/passwd""#,
                "must be an s3:// reference",
            ),
            (TRANSCRIBE, r#""language":"en""#, "body.file must be"),
            (TRANSCRIBE, r#""file":42"#, "body.file must be"),
            (TRANSCRIBE, r#""file":"data:garbage""#, "data URL must be"),
            (
                TRANSCRIBE,
                r#""file":"data:audio/wav,QUJD""#,
                "data URL must be",
            ),
            (
                TRANSCRIBE,
                r#""file":"data:a b;base64,QUJD""#,
                "data URL must be",
            ),
            (
                TRANSCRIBE,
                r#""file":"data:audio/wav;base64,!!!!""#,
                "invalid base64",
            ),
            (
                TRANSCRIBE,
                r#""file":"data:audio/wav;base64,QUJ""#,
                "invalid base64",
            ),
            (
                TRANSCRIBE,
                r#""file":"data:audio/wav;base64,Q===""#,
                "invalid base64",
            ),
            (TRANSCRIBE, &chunk, "invalid base64"),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","response_format":"text""#,
                "json, verbose_json",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","gcs_uri":null"#,
                "body.gcs_uri is not accepted",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","GCS_URI":"x""#,
                "body.gcs_uri is not accepted",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","File_Base64":"x""#,
                "must be spelled file_base64",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","url":"http://169.254.169.254/""#,
                "body.url is not accepted",
            ),
            (
                TRANSCRIBE,
                r#""file":"s3://media/a.wav","mask":"x""#,
                "body.mask is not accepted",
            ),
            (
                TRANSCRIBE,
                &with_url(r#""file_base64":"QUJD""#),
                "file_base64 is not supported",
            ),
            (
                TRANSCRIBE,
                &with_url(r#""file_base64":42"#),
                "file_base64 is not supported",
            ),
            (EDIT, r#""prompt":"x""#, "non-empty list"),
            (EDIT, r#""images":[]"#, "non-empty list"),
            (
                EDIT,
                r#""images":[{"file_id":"file-abc"}]"#,
                "file_id is not supported",
            ),
            (
                EDIT,
                r#""images":[{"image_url":42}]"#,
                "images[0].image_url must be a string",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"s3://files/pfx/{mine}/a.png"},{"image_url":"s3://files/pfx/{other}/b.png"}]"#,
                "body.images[1].image_url",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"s3://files/pfx/{mine}/a.png","IMAGE_URL":"s3://files/pfx/{other}/b.png"}]"#,
                "must be spelled image_url",
            ),
            (
                "/api/v1/images/edits",
                r#""file":"s3://files/pfx/{mine}/a.wav","images":[{"image_url":"s3://files/pfx/{other}/b.png"}]"#,
                "outside this tenant's files",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"data:text/plain;base64,QUJD"}]"#,
                "data:image/",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"https://example.com/a.png"}]"#,
                "must be an s3:// reference",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"data:image/png;base64,iVBORw=="}],"mask":{}"#,
                "body.mask is not accepted",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"data:image/png;base64,iVBORw=="}],"url[]":["x"]"#,
                "body.url[] is not accepted",
            ),
            (
                EDIT,
                r#""images":[{"image_url":"data:image/png;base64,iVBORw=="}],"response_format":"url""#,
                "one of b64_json",
            ),
        ] {
            let error = check(endpoint, fields).expect_err(fields).to_string();
            assert!(error.contains(message), "{fields}: {error}");
        }
    }

    #[test]
    fn the_tenant_folder_is_guarded_only_in_the_files_bucket() {
        let body = format!(
            r#"{{"file":"s3://files/{}/a.wav"}}"#,
            tenant_folder("other")
        );
        assert_eq!(check_in(None, TRANSCRIBE, &body), Ok(()));
        let files = FilesBucket {
            bucket: "files".to_owned(),
            prefix: None,
        };
        assert!(check_in(Some(&files), TRANSCRIBE, &body).is_err());
        let own = body.replace(&tenant_folder("other"), &tenant_folder("mine"));
        assert_eq!(check_in(Some(&files), TRANSCRIBE, &own), Ok(()));
        let chat: Endpoint = "/v1/chat/completions".parse().unwrap();
        assert!(MediaRules::new(&chat, "mine", Some(&files), &[]).is_none());
    }

    #[test]
    fn signed_urls_are_parsed_strictly() {
        let expected = SignedUrl {
            active_at: SIGNED_AT,
            expires_at: SIGNED_AT + 3_600,
        };
        let q = query();
        for good in [
            signed(),
            signed().replace("X-Goog-", "x-goog-"),
            signed().replace("storage.googleapis.com", "Storage.GoogleAPIs.com"),
            format!("https://bkt.storage.googleapis.com/a.wav?{q}"),
            format!("https://storage.googleapis.com/bkt/dir%2Fa%20b.wav?{q}"),
            signed()
                .replace("RSA", "HMAC")
                .replace(&"ab".repeat(256), &"AB".repeat(32)),
        ] {
            assert_eq!(SignedUrl::parse(&good, &hosts()), Ok(expected), "{good}");
        }
        for (bad, error) in [
            (
                format!(
                    "https://storage.googleapis.com/{}?{q}",
                    "a/".repeat(MAX_URL_BYTES)
                ),
                SignedUrlError::TooLong,
            ),
            (
                "https://storage.googleapis.com/bkt/a.wav".to_owned(),
                SignedUrlError::NotAnObject,
            ),
            (
                format!("https://storage.googleapis.com/bkt?{q}"),
                SignedUrlError::NotAnObject,
            ),
            (
                format!("https://storage.googleapis.com//a.wav?{q}"),
                SignedUrlError::NotAnObject,
            ),
            (
                format!("https://bkt.storage.googleapis.com/?{q}"),
                SignedUrlError::NotAnObject,
            ),
            (format!("{}#frag", signed()), SignedUrlError::NotAnObject),
            (
                signed().replace("a.wav", "a b.wav"),
                SignedUrlError::NotAnObject,
            ),
            (
                signed().replace("a.wav", "%zz"),
                SignedUrlError::NotAnObject,
            ),
            (
                format!("https://evil.example\\@storage.googleapis.com/bkt/a?{q}"),
                SignedUrlError::NotAnObject,
            ),
            (
                format!("https://user@storage.googleapis.com/bkt/a?{q}"),
                SignedUrlError::Host,
            ),
            (
                format!("https://storage.googleapis.com@evil.example/bkt/a?{q}"),
                SignedUrlError::Host,
            ),
            (
                format!("https://storage.googleapis.com:8443/bkt/a?{q}"),
                SignedUrlError::Host,
            ),
            (
                format!("https://storage.googleapis.com.evil.example/bkt/a?{q}"),
                SignedUrlError::Host,
            ),
            (
                format!("https://other.storage.googleapis.com/a?{q}"),
                SignedUrlError::Host,
            ),
            (
                format!("https://169.254.169.254/bkt/a?{q}"),
                SignedUrlError::Host,
            ),
            (
                signed().replace("&X-Goog-Signature=", "&x="),
                SignedUrlError::Signature,
            ),
            (signed().replace("=ab", "=zz"), SignedUrlError::Signature),
            (format!("{}a", signed()), SignedUrlError::Signature),
            (signed().replace("RSA", "HMAC"), SignedUrlError::Signature),
            (
                signed().replace("GOOG4-RSA-SHA256", "AWS4-HMAC-SHA256"),
                SignedUrlError::Signature,
            ),
            (
                signed().replace("X-Goog-Credential", "x"),
                SignedUrlError::Signature,
            ),
            (
                signed().replace("X-Goog-SignedHeaders", "x"),
                SignedUrlError::Signature,
            ),
            (
                format!("{}&X-Goog-Expires=604800", signed()),
                SignedUrlError::Signature,
            ),
            (
                format!("{}&x-goog-expires=604800", signed()),
                SignedUrlError::Signature,
            ),
            (format!("{};a=b", signed()), SignedUrlError::Signature),
            (
                signed().replace("Expires=3600", "Expires=0"),
                SignedUrlError::Signature,
            ),
            (
                signed().replace("Expires=3600", "Expires=-1"),
                SignedUrlError::Signature,
            ),
            (
                signed().replace("Expires=3600", "Expires=604801"),
                SignedUrlError::Signature,
            ),
            (
                signed().replace("20261221T000000Z", "20261321T000000Z"),
                SignedUrlError::Signature,
            ),
        ] {
            assert_eq!(SignedUrl::parse(&bad, &hosts()), Err(error), "{bad}");
        }
        assert_eq!(SignedUrl::parse(&signed(), &[]), Err(SignedUrlError::Host));
    }

    #[test]
    fn signed_urls_are_active_until_they_expire() {
        let url = SignedUrl::parse(&signed(), &hosts()).unwrap();
        assert_eq!(url.check_active(SIGNED_AT - 900), Ok(()));
        assert_eq!(
            url.check_active(SIGNED_AT - 901),
            Err(SignedUrlError::NotActive)
        );
        assert_eq!(url.check_outlives(SIGNED_AT + 3_599), Ok(()));
        assert_eq!(
            url.check_outlives(SIGNED_AT + 3_600),
            Err(SignedUrlError::Expired)
        );
    }

    #[test]
    fn an_unrouted_signed_url_is_left_for_dispatch() {
        let endpoint: Endpoint = TRANSCRIBE.parse().unwrap();
        let hosts = hosts();
        let rules = MediaRules::new(&endpoint, "mine", None, &hosts).unwrap();
        let body = raw(r#"{"file":"https://example.com/a.wav"}"#);
        assert_eq!(rules.check(&body, false, SIGNED_AT), Ok(()));
        assert_eq!(
            rules.check(&body, true, SIGNED_AT),
            Err(SignedUrlError::NotAnObject.into())
        );
    }

    #[test]
    fn errors_never_quote_a_signed_url() {
        for url in [
            signed().replace("storage.", "secret-host."),
            signed().replace("RSA", "none"),
            signed().replace("bkt/a.wav", "a.wav"),
        ] {
            let error = check(TRANSCRIBE, &format!(r#""file":"{url}""#)).unwrap_err();
            for text in [error.to_string(), format!("{error:?}")] {
                assert!(!text.contains("https://"), "{text}");
                assert!(!text.contains("abab"), "{text}");
            }
        }
    }

    #[test]
    fn a_signed_url_moves_to_gcs_uri() {
        let endpoint: Endpoint = TRANSCRIBE.parse().unwrap();
        let url = signed();
        let body = raw(&format!(
            r#"{{"model":"m","file":"{url}","temperature":1.50,"n":12345678901234567890123}}"#
        ));
        let rewritten = rewrite_signed_url(&endpoint, &body, true, &hosts(), SIGNED_AT)
            .unwrap()
            .unwrap();
        assert_eq!(
            rewritten.get(),
            format!(
                r#"{{"gcs_uri":"{url}","model":"m","n":12345678901234567890123,"temperature":1.50}}"#
            )
        );
        assert_eq!(
            rewrite_signed_url(&endpoint, &body, false, &hosts(), SIGNED_AT).unwrap_err(),
            MediaError::NoProvider
        );
        assert_eq!(
            rewrite_signed_url(&endpoint, &body, true, &hosts(), SIGNED_AT + 3_600).unwrap_err(),
            SignedUrlError::Expired.into()
        );
        for (endpoint, body) in [
            (TRANSCRIBE, r#"{"file":"s3://b/k"}"#),
            (EDIT, r#"{"file":"https://x"}"#),
            ("/v1/chat/completions", r#"{"file":"https://x"}"#),
        ] {
            let endpoint: Endpoint = endpoint.parse().unwrap();
            assert!(
                rewrite_signed_url(&endpoint, &raw(body), false, &hosts(), SIGNED_AT)
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn basic_dates() {
        for (text, seconds) in [
            ("19700101T000000Z", Some(0)),
            ("20000229T235959Z", Some(951_868_799)),
            ("20261221T000000Z", Some(SIGNED_AT)),
            ("21000301T000000Z", Some(4_107_542_400)),
            ("21000229T000000Z", None),
            ("20260431T000000Z", None),
            ("20260001T000000Z", None),
            ("20260100T000000Z", None),
            ("20260101T240000Z", None),
            ("20260101T006000Z", None),
            ("20260101T000060Z", None),
            ("20260101 000000Z", None),
            ("20260101T000000", None),
            ("+0260101T000000Z", None),
            ("2026010\u{e9}000000Z", None),
        ] {
            assert_eq!(parse_basic_date(text), seconds, "{text}");
        }
    }
}
