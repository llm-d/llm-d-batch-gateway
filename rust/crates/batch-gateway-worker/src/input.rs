//! Batch input files: splitting a byte stream into request lines, the
//! validation rules of a line, and extraction of its request body.

use std::collections::VecDeque;

use batch_gateway_core::{
    batches::{endpoint::Endpoint, ledger::PrefixHash},
    files::{model::FileStream, service::FileServiceError},
};
use futures::StreamExt as _;
use serde::Deserialize;
use serde_json::value::RawValue;

/// One physical line, without its terminator.
#[derive(Debug, Eq, PartialEq)]
enum Physical {
    /// The line's bytes and the offset of its first byte in the stream.
    Bytes(Vec<u8>, u64),
    /// The line was longer than the limit.
    TooLarge,
}

/// Splits a byte stream into physical lines at `\n`, dropping a `\r` before
/// it, and refusing to buffer more than `max` bytes of one line.
#[derive(Debug)]
struct Splitter {
    /// Bytes of the current line.
    buffer: Vec<u8>,
    /// The current line already crossed the limit.
    oversized: bool,
    /// Most bytes in one line.
    max: usize,
    /// Offset in the stream of the current line's first byte.
    start: u64,
    /// Offset in the stream of the next byte fed.
    position: u64,
}

impl Splitter {
    /// A splitter for lines of at most `max` bytes.
    const fn new(max: usize) -> Self {
        Self {
            buffer: Vec::new(),
            oversized: false,
            max,
            start: 0,
            position: 0,
        }
    }

    /// Append `segment` to the current line.
    fn extend(&mut self, segment: &[u8]) {
        self.position = self
            .position
            .saturating_add(u64::try_from(segment.len()).unwrap_or(u64::MAX));
        if self.oversized {
            return;
        }
        if self.buffer.len().saturating_add(segment.len()) > self.max.saturating_add(1) {
            self.oversized = true;
            self.buffer = Vec::new();
        } else {
            self.buffer.extend_from_slice(segment);
        }
    }

    /// End the current line.
    fn take(&mut self) -> Physical {
        if self.buffer.last() == Some(&b'\r') {
            self.buffer.pop();
        }
        let line = if self.oversized || self.buffer.len() > self.max {
            Physical::TooLarge
        } else {
            Physical::Bytes(std::mem::take(&mut self.buffer), self.start)
        };
        self.oversized = false;
        self.buffer = Vec::new();
        line
    }

    /// Feed `chunk`, appending completed lines to `out`.
    fn push(&mut self, mut chunk: &[u8], out: &mut VecDeque<Physical>) {
        while let Some(at) = chunk.iter().position(|byte| *byte == b'\n') {
            let (segment, rest) = chunk.split_at(at);
            self.extend(segment);
            out.push_back(self.take());
            self.position = self.position.saturating_add(1);
            self.start = self.position;
            chunk = rest.get(1..).unwrap_or_default();
        }
        self.extend(chunk);
    }

    /// End of input: the unterminated last line, if any.
    fn finish(&mut self) -> Option<Physical> {
        (self.oversized || !self.buffer.is_empty()).then(|| self.take())
    }
}

/// What a request line holds.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum LineContent {
    /// The line's bytes.
    Bytes(Vec<u8>),
    /// The line was longer than the limit.
    TooLarge,
}

/// One request line: a physical line that is not blank.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct InputLine {
    /// Zero-based position among request lines.
    pub(crate) ordinal: u64,
    /// One-based physical line number.
    pub(crate) number: u64,
    /// Offset in the stream of the line's first byte; zero for a line that
    /// is too large.
    pub(crate) offset: u64,
    /// The line.
    pub(crate) content: LineContent,
}

/// Request lines of an input file, read from its content stream.
pub(crate) struct InputLines {
    /// The content stream.
    stream: FileStream<FileServiceError>,
    /// Splits the stream.
    splitter: Splitter,
    /// Completed physical lines not yet returned.
    ready: VecDeque<Physical>,
    /// Physical lines returned or skipped.
    number: u64,
    /// Request lines returned.
    ordinal: u64,
    /// The stream ended.
    ended: bool,
}

impl InputLines {
    /// Request lines of `stream`, each at most `max_line_bytes` long.
    pub(crate) fn new(stream: FileStream<FileServiceError>, max_line_bytes: usize) -> Self {
        Self {
            stream,
            splitter: Splitter::new(max_line_bytes),
            ready: VecDeque::new(),
            number: 0,
            ordinal: 0,
            ended: false,
        }
    }

    /// The next request line, skipping blank lines.
    pub(crate) async fn next(&mut self) -> Result<Option<InputLine>, FileServiceError> {
        loop {
            if let Some(physical) = self.ready.pop_front() {
                self.number = self.number.saturating_add(1);
                let (content, offset) = match physical {
                    Physical::Bytes(bytes, _) if bytes.iter().all(u8::is_ascii_whitespace) => {
                        continue;
                    }
                    Physical::Bytes(bytes, offset) => (LineContent::Bytes(bytes), offset),
                    Physical::TooLarge => (LineContent::TooLarge, 0),
                };
                let line = InputLine {
                    ordinal: self.ordinal,
                    number: self.number,
                    offset,
                    content,
                };
                self.ordinal = self.ordinal.saturating_add(1);
                return Ok(Some(line));
            }
            if self.ended {
                return Ok(None);
            }
            match self.stream.next().await {
                Some(chunk) => self.splitter.push(&chunk?, &mut self.ready),
                None => {
                    self.ended = true;
                    self.ready.extend(self.splitter.finish());
                }
            }
        }
    }
}

/// Why a line is invalid. The codes are stable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LineErrorCode {
    /// Not a JSON object.
    InvalidJson,
    /// `custom_id` missing, not a string, empty or holding a control
    /// character.
    InvalidCustomId,
    /// `custom_id` repeats an earlier line's.
    DuplicateCustomId,
    /// `method` is not `POST`.
    InvalidMethod,
    /// `url` is not the batch endpoint.
    InvalidUrl,
    /// `body` missing or not a JSON object.
    InvalidBody,
    /// `body.model` holds a control character.
    InvalidModel,
    /// `body.stream` asks for a streamed response.
    StreamNotSupported,
    /// `body` references media the gateway refuses.
    InvalidMedia,
    /// The line is longer than the limit.
    LineTooLarge,
}

impl LineErrorCode {
    /// The code as written in batch errors.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidJson => "invalid_json_line",
            Self::InvalidCustomId => "invalid_custom_id",
            Self::DuplicateCustomId => "duplicate_custom_id",
            Self::InvalidMethod => "invalid_method",
            Self::InvalidUrl => "invalid_url",
            Self::InvalidBody => "invalid_body",
            Self::InvalidModel => "invalid_model",
            Self::StreamNotSupported => "stream_not_supported",
            Self::InvalidMedia => "invalid_media",
            Self::LineTooLarge => "line_too_large",
        }
    }

    /// The request field the error is about.
    pub(crate) const fn param(self) -> Option<&'static str> {
        match self {
            Self::InvalidJson | Self::LineTooLarge => None,
            Self::InvalidCustomId | Self::DuplicateCustomId => Some("custom_id"),
            Self::InvalidMethod => Some("method"),
            Self::InvalidUrl => Some("url"),
            Self::InvalidBody | Self::InvalidMedia => Some("body"),
            Self::InvalidModel => Some("body.model"),
            Self::StreamNotSupported => Some("body.stream"),
        }
    }
}

/// An invalid line.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct LineError {
    /// What is wrong.
    pub(crate) code: LineErrorCode,
    /// Human-readable description.
    pub(crate) message: String,
}

impl LineError {
    /// An error with `code` and `message`.
    fn new(code: LineErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// The fields of a request line, unparsed.
#[derive(Deserialize)]
struct RawLine<'a> {
    /// `custom_id`.
    #[serde(borrow, default)]
    custom_id: Option<&'a RawValue>,
    /// `method`.
    #[serde(borrow, default)]
    method: Option<&'a RawValue>,
    /// `url`.
    #[serde(borrow, default)]
    url: Option<&'a RawValue>,
    /// `body`.
    #[serde(borrow, default)]
    body: Option<&'a RawValue>,
}

/// The members of a request body the gateway reads.
#[derive(Deserialize)]
struct BodyFields<'a> {
    /// `model`, any JSON value.
    #[serde(borrow, default)]
    model: Option<&'a RawValue>,
    /// `stream`, any JSON value.
    #[serde(borrow, default)]
    stream: Option<&'a RawValue>,
    /// `messages`, any JSON value.
    #[serde(borrow, default)]
    messages: Option<&'a RawValue>,
}

/// One chat message, as far as the system prompt hash needs it.
#[derive(Deserialize)]
struct Message<'a> {
    /// `role`.
    #[serde(borrow, default)]
    role: Option<std::borrow::Cow<'a, str>>,
    /// `content`, any JSON value.
    #[serde(borrow, default)]
    content: Option<&'a RawValue>,
}

/// One part of an array message content.
#[derive(Deserialize)]
struct ContentPart<'a> {
    /// `type`.
    #[serde(borrow, default, rename = "type")]
    kind: Option<std::borrow::Cow<'a, str>>,
    /// `text`.
    #[serde(borrow, default)]
    text: Option<std::borrow::Cow<'a, str>>,
}

/// A valid request line.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ValidLine {
    /// The client's line identifier.
    pub(crate) custom_id: String,
    /// `body.model` when it is a non-empty string.
    pub(crate) model: Option<String>,
    /// Hash of the first non-empty system message.
    pub(crate) prefix_hash: PrefixHash,
}

/// The text of a message `content`: a string, or the concatenated `text`
/// of the `text` parts of an array. Anything else has no text.
fn message_text(content: Option<&RawValue>) -> std::borrow::Cow<'_, str> {
    let Some(content) = content else {
        return std::borrow::Cow::Borrowed("");
    };
    if let Ok(text) = serde_json::from_str::<std::borrow::Cow<'_, str>>(content.get()) {
        return text;
    }
    serde_json::from_str::<Vec<ContentPart<'_>>>(content.get())
        .map(|parts| {
            let mut joined = String::new();
            for part in parts {
                if part.kind.as_deref() == Some("text")
                    && let Some(text) = part.text
                {
                    joined.push_str(&text);
                }
            }
            std::borrow::Cow::Owned(joined)
        })
        .unwrap_or(std::borrow::Cow::Borrowed(""))
}

/// The hash of the first `system` message with non-empty text, or
/// [`PrefixHash::NONE`], also when `messages` is not an array of messages.
fn prefix_hash(messages: Option<&RawValue>) -> PrefixHash {
    struct FirstSystemHash(PrefixHash);

    impl<'de> serde::Deserialize<'de> for FirstSystemHash {
        fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct SeqVisitor;
            impl<'de> serde::de::Visitor<'de> for SeqVisitor {
                type Value = FirstSystemHash;
                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a sequence of messages")
                }
                fn visit_seq<A: serde::de::SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<FirstSystemHash, A::Error> {
                    let mut found = None;
                    while let Some(message) = seq.next_element::<Message<'de>>()? {
                        if found.is_none() && message.role.as_deref() == Some("system") {
                            let text = message_text(message.content);
                            if !text.is_empty() {
                                found = Some(PrefixHash::of(&text));
                            }
                        }
                    }
                    Ok(FirstSystemHash(found.unwrap_or(PrefixHash::NONE)))
                }
            }
            d.deserialize_seq(SeqVisitor)
        }
    }

    messages
        .and_then(|messages| serde_json::from_str::<FirstSystemHash>(messages.get()).ok())
        .map_or(PrefixHash::NONE, |found| found.0)
}

/// A JSON string value, if `raw` is one, borrowing when unescaped.
fn str_value(raw: Option<&RawValue>) -> Option<std::borrow::Cow<'_, str>> {
    raw.and_then(|raw| serde_json::from_str::<std::borrow::Cow<'_, str>>(raw.get()).ok())
}

/// Check a request line against the batch endpoint.
pub(crate) fn validate(bytes: &[u8], endpoint: &Endpoint) -> Result<ValidLine, LineError> {
    let not_object = |detail: String| {
        LineError::new(
            LineErrorCode::InvalidJson,
            format!("the line is not a valid JSON object{detail}"),
        )
    };
    if bytes.trim_ascii_start().first() != Some(&b'{') {
        return Err(not_object(String::new()));
    }
    let line: RawLine<'_> =
        serde_json::from_slice(bytes).map_err(|error| not_object(format!(": {error}")))?;
    let custom_id = str_value(line.custom_id)
        .filter(|id| !id.is_empty() && !id.chars().any(char::is_control))
        .map(std::borrow::Cow::into_owned)
        .ok_or_else(|| {
            LineError::new(
                LineErrorCode::InvalidCustomId,
                "custom_id must be a non-empty string without control characters",
            )
        })?;
    if str_value(line.method).as_deref() != Some("POST") {
        return Err(LineError::new(
            LineErrorCode::InvalidMethod,
            "method must be POST",
        ));
    }
    if str_value(line.url).as_deref() != Some(endpoint.as_str()) {
        return Err(LineError::new(
            LineErrorCode::InvalidUrl,
            format!("url must be the batch endpoint {}", endpoint.as_str()),
        ));
    }
    let body = line
        .body
        .filter(|body| body.get().starts_with('{'))
        .ok_or_else(|| LineError::new(LineErrorCode::InvalidBody, "body must be a JSON object"))?;
    let fields = serde_json::from_str::<BodyFields<'_>>(body.get()).ok();
    if fields
        .as_ref()
        .and_then(|fields| fields.stream)
        .is_some_and(|stream| !matches!(stream.get(), "false" | "null"))
    {
        return Err(LineError::new(
            LineErrorCode::StreamNotSupported,
            "streaming is not supported in batch requests",
        ));
    }
    let (model, messages) = fields.map_or((None, None), |fields| (fields.model, fields.messages));
    let model = str_value(model)
        .filter(|model| !model.is_empty())
        .map(std::borrow::Cow::into_owned);
    if model
        .as_deref()
        .is_some_and(|model| model.chars().any(char::is_control))
    {
        return Err(LineError::new(
            LineErrorCode::InvalidModel,
            "body.model must not contain control characters",
        ));
    }
    Ok(ValidLine {
        custom_id,
        model,
        prefix_hash: prefix_hash(messages),
    })
}

/// The `body` of a request line, byte for byte.
#[derive(Deserialize)]
struct OwnedBody {
    /// `body`.
    body: Box<RawValue>,
}

/// The request body of a valid line, byte for byte.
pub(crate) fn body(bytes: &[u8]) -> Option<Box<RawValue>> {
    serde_json::from_slice::<OwnedBody>(bytes)
        .ok()
        .map(|line| line.body)
        .filter(|body| body.get().starts_with('{'))
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use batch_gateway_core::batches::ledger::PrefixHash;
    use batch_gateway_core::{
        batches::endpoint::EndpointAllowlist, files::service::FileServiceError,
    };
    use bytes::Bytes;
    use futures::StreamExt as _;

    use crate::input::{
        InputLine, InputLines, LineContent, LineErrorCode, Physical, Splitter, ValidLine, body,
        validate,
    };

    fn split(chunks: &[&[u8]], max: usize) -> Vec<Physical> {
        let mut splitter = Splitter::new(max);
        let mut out = VecDeque::new();
        for chunk in chunks {
            splitter.push(chunk, &mut out);
        }
        out.extend(splitter.finish());
        out.into()
    }

    fn bytes(line: &str, offset: u64) -> Physical {
        Physical::Bytes(line.as_bytes().to_vec(), offset)
    }

    #[test]
    fn lines_split_across_chunks_and_terminators() {
        assert_eq!(
            split(&[b"ab", b"c\nd", b"e\r\n", b"\n", b"f"], 10),
            [bytes("abc", 0), bytes("de", 4), bytes("", 8), bytes("f", 9)]
        );
        assert_eq!(split(&[b"a\n"], 10), [bytes("a", 0)]);
        assert_eq!(split(&[b""], 10), []);
        assert_eq!(split(&[b"a\r"], 10), [bytes("a", 0)]);
        assert_eq!(split(&[b"\r\n\r\n"], 10), [bytes("", 0), bytes("", 2)]);
    }

    #[test]
    fn long_lines_are_flagged_without_buffering() {
        assert_eq!(
            split(&[b"12345", b"6\n123", b"45\nx"], 5),
            [Physical::TooLarge, bytes("12345", 7), bytes("x", 13)]
        );
        assert_eq!(split(&[b"12345\r\n"], 5), [bytes("12345", 0)]);
        assert_eq!(split(&[b"123456"], 5), [Physical::TooLarge]);
        assert_eq!(
            split(&[b"1234567890", b"1234567890\nok"], 5),
            [Physical::TooLarge, bytes("ok", 21)]
        );
    }

    #[tokio::test]
    async fn blank_lines_are_skipped_and_numbered() {
        let chunks: Vec<Result<Bytes, FileServiceError>> = vec![
            Ok(Bytes::from_static(b"\n  \na\n\t\r\n")),
            Ok(Bytes::from_static(b"bbbbbbbb\nc")),
        ];
        let mut lines = InputLines::new(futures::stream::iter(chunks).boxed(), 4);
        let mut got = Vec::new();
        while let Some(line) = lines.next().await.unwrap() {
            got.push(line);
        }
        assert_eq!(
            got,
            [
                InputLine {
                    ordinal: 0,
                    number: 3,
                    offset: 4,
                    content: LineContent::Bytes(b"a".to_vec())
                },
                InputLine {
                    ordinal: 1,
                    number: 5,
                    offset: 0,
                    content: LineContent::TooLarge
                },
                InputLine {
                    ordinal: 2,
                    number: 6,
                    offset: 18,
                    content: LineContent::Bytes(b"c".to_vec())
                },
            ]
        );
        assert!(lines.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn stream_errors_propagate() {
        let chunks: Vec<Result<Bytes, FileServiceError>> = vec![
            Ok(Bytes::from_static(b"a")),
            Err(FileServiceError::NotFound),
        ];
        let mut lines = InputLines::new(futures::stream::iter(chunks).boxed(), 4);
        assert!(matches!(
            lines.next().await,
            Err(FileServiceError::NotFound)
        ));
    }

    fn endpoint() -> batch_gateway_core::batches::endpoint::Endpoint {
        EndpointAllowlist::new::<[&str; 0], &str>([])
            .unwrap()
            .parse("/v1/chat/completions")
            .unwrap()
    }

    #[test]
    fn valid_lines_yield_custom_id_and_model() {
        let line = br#"{"custom_id":"r-1","method":"POST","url":"/v1/chat/completions","body":{"model":"m","messages":[]},"extra":1}"#;
        assert_eq!(
            validate(line, &endpoint()),
            Ok(ValidLine {
                custom_id: "r-1".to_owned(),
                model: Some("m".to_owned()),
                prefix_hash: PrefixHash::NONE,
            })
        );
        for (body, model) in [
            (r#"{}"#, None),
            (r#"{"model":""}"#, None),
            (r#"{"model":7}"#, None),
            (r#"{"model":"é"}"#, Some("\u{e9}")),
        ] {
            let line = format!(
                r#"{{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{body}}}"#
            );
            assert_eq!(
                validate(line.as_bytes(), &endpoint())
                    .unwrap()
                    .model
                    .as_deref(),
                model,
                "{body}"
            );
        }
    }

    fn hash_of(body: &str) -> PrefixHash {
        let line = format!(
            r#"{{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{body}}}"#
        );
        validate(line.as_bytes(), &endpoint()).unwrap().prefix_hash
    }

    #[test]
    fn the_prefix_hash_is_the_first_non_empty_system_prompt() {
        let prompt = PrefixHash::of("You are terse.");
        for (body, hash) in [
            (
                r#"{"messages":[{"role":"system","content":"You are terse."}]}"#,
                prompt,
            ),
            (
                r#"{"messages":[{"role":"user","content":"hi"},{"role":"system","content":"You are terse."}]}"#,
                prompt,
            ),
            (
                r#"{"messages":[{"role":"system","content":""},{"role":"system","content":"You are terse."},{"role":"system","content":"other"}]}"#,
                prompt,
            ),
            (
                r#"{"messages":[{"role":"system","content":[{"type":"text","text":"You are "},{"type":"image_url","text":"x"},{"type":"text","text":"terse."}]}]}"#,
                prompt,
            ),
            (
                r#"{"messages":[{"role":"system","content":[{"type":"image_url"}]},{"role":"system","content":"You are terse."}]}"#,
                prompt,
            ),
            (
                r#"{"messages":[{"role":"user","content":"hi"}]}"#,
                PrefixHash::NONE,
            ),
            (
                r#"{"messages":[{"role":"system","content":7}]}"#,
                PrefixHash::NONE,
            ),
            (r#"{"messages":[{"role":"system"}]}"#, PrefixHash::NONE),
            (
                r#"{"messages":[{"role":"system","content":"A"},5]}"#,
                PrefixHash::NONE,
            ),
            (
                r#"{"messages":[5,{"role":"system","content":"A"}]}"#,
                PrefixHash::NONE,
            ),
            (
                r#"{"messages":[{"role":"system","content":"A"},{"role":7}]}"#,
                PrefixHash::NONE,
            ),
            (
                r#"{"messages":[{"role":"system","content":"A"},null]}"#,
                PrefixHash::NONE,
            ),
            (
                r#"{"messages":[{"role":null,"content":"x"},{"role":"system","content":"A","name":"n"}]}"#,
                PrefixHash::of("A"),
            ),
            (r#"{"messages":"nope"}"#, PrefixHash::NONE),
            (r#"{"prompt":"You are terse."}"#, PrefixHash::NONE),
            (r#"{}"#, PrefixHash::NONE),
        ] {
            assert_eq!(hash_of(body), hash, "{body}");
        }
    }

    #[test]
    fn only_an_explicit_non_streaming_request_is_accepted() {
        for body in [
            r#"{"stream":false}"#,
            r#"{"stream":null}"#,
            r#"{"stream" : false}"#,
            r#"{}"#,
        ] {
            let line = format!(
                r#"{{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{body}}}"#
            );
            assert!(validate(line.as_bytes(), &endpoint()).is_ok(), "{body}");
        }
        for body in [
            r#"{"stream":true}"#,
            r#"{"model":"m","stream":true}"#,
            r#"{"stream":"true"}"#,
            r#"{"stream":1}"#,
        ] {
            let line = format!(
                r#"{{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{body}}}"#
            );
            let error = validate(line.as_bytes(), &endpoint()).unwrap_err();
            assert_eq!(error.code, LineErrorCode::StreamNotSupported, "{body}");
            assert_eq!(
                error.message,
                "streaming is not supported in batch requests"
            );
        }
        assert_eq!(
            LineErrorCode::StreamNotSupported.as_str(),
            "stream_not_supported"
        );
        assert_eq!(
            LineErrorCode::StreamNotSupported.param(),
            Some("body.stream")
        );
    }

    #[test]
    fn invalid_lines_name_a_stable_code() {
        let cases: [(&str, LineErrorCode); 18] = [
            ("not json", LineErrorCode::InvalidJson),
            ("[1]", LineErrorCode::InvalidJson),
            (r#"{"custom_id":"a""#, LineErrorCode::InvalidJson),
            (
                r#"{"method":"POST","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidCustomId,
            ),
            (
                r#"{"custom_id":"","method":"POST","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidCustomId,
            ),
            (
                r#"{"custom_id":7,"method":"POST","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidCustomId,
            ),
            (
                r#"{"custom_id":"a","method":"GET","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidMethod,
            ),
            (
                r#"{"custom_id":"a","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidMethod,
            ),
            (
                r#"{"custom_id":"a","method":"post","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidMethod,
            ),
            (
                r#"{"custom_id":"a","method":"POST","url":"/v1/embeddings","body":{}}"#,
                LineErrorCode::InvalidUrl,
            ),
            (
                r#"{"custom_id":"a","method":"POST","url":"/v1/chat/completions"}"#,
                LineErrorCode::InvalidBody,
            ),
            (
                r#"{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":[]}"#,
                LineErrorCode::InvalidBody,
            ),
            (
                r#"{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":"{}"}"#,
                LineErrorCode::InvalidBody,
            ),
            (
                r#"{"custom_id":"a\u0000b","method":"POST","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidCustomId,
            ),
            (
                r#"{"custom_id":"a\nb","method":"POST","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidCustomId,
            ),
            (
                r#"{"custom_id":"a\u007fb","method":"POST","url":"/v1/chat/completions","body":{}}"#,
                LineErrorCode::InvalidCustomId,
            ),
            (
                r#"{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{"model":"m\u0000"}}"#,
                LineErrorCode::InvalidModel,
            ),
            (
                r#"{"custom_id":"a","method":"POST","url":"/v1/chat/completions","body":{"model":"\u0085m"}}"#,
                LineErrorCode::InvalidModel,
            ),
        ];
        for (line, code) in cases {
            let error = validate(line.as_bytes(), &endpoint()).unwrap_err();
            assert_eq!(error.code, code, "{line}: {}", error.message);
        }
        assert_eq!(LineErrorCode::InvalidJson.as_str(), "invalid_json_line");
        assert_eq!(LineErrorCode::DuplicateCustomId.param(), Some("custom_id"));
        assert_eq!(LineErrorCode::LineTooLarge.param(), None);
        assert_eq!(LineErrorCode::InvalidModel.as_str(), "invalid_model");
        assert_eq!(LineErrorCode::InvalidModel.param(), Some("body.model"));
        assert!(
            validate(
                r#"{"custom_id":"tab\u00e9 \ud83d\ude00","method":"POST","url":"/v1/chat/completions","body":{}}"#
                    .as_bytes(),
                &endpoint()
            )
            .is_ok(),
            "non-ASCII text is not a control character"
        );
    }

    #[test]
    fn bodies_are_extracted_byte_for_byte() {
        let original = r#"{ "model" : "m",  "x": 1.0e0, "s": "é\/" }"#;
        let line = format!(r#"{{"body": {original} , "custom_id":"a"}}"#);
        assert_eq!(body(line.as_bytes()).unwrap().get(), original);
        assert!(body(br#"{"body":[]}"#).is_none());
        assert!(body(b"nope").is_none());
    }
}
