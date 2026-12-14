//! Explicit conversion of public fields. Implementation-only fields are kept in
//! the handoff journal and restored when returning to their original implementation.
use super::require;
use anyhow::Context as _;
use batch_gateway_core::{
    batches::{
        completion_window::CompletionWindow,
        contracts::{BatchError, BatchUsage},
        endpoint::Endpoint,
        metadata::Metadata,
        model::{BatchId, BatchStatus},
    },
    files::{
        contracts::FilePurpose,
        model::{FileExpiration, FileId},
    },
    owner::StateOwner,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) fn text<'a>(v: &'a Value, key: &str) -> anyhow::Result<&'a str> {
    v.get(key)
        .and_then(Value::as_str)
        .with_context(|| format!("missing or invalid {key}"))
}
fn value(v: &Value, key: &str) -> Value {
    v.get(key).cloned().unwrap_or(Value::Null)
}
fn number(v: &Value, key: &str) -> anyhow::Result<i64> {
    v.get(key)
        .and_then(Value::as_i64)
        .with_context(|| format!("invalid integer {key}"))
}
fn owner(row: &Value) -> anyhow::Result<&str> {
    let tenant = text(row, "tenant_id")?;
    StateOwner::from_trusted_parts(tenant, "trusted-header", tenant)?;
    Ok(tenant)
}
fn go_key(tenant: &str, id: &str, filename: &str) -> anyhow::Result<String> {
    let hash = openssl::sha::sha256(tenant.as_bytes());
    let hex: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    let prefix = hex.get(..61).context("SHA256 hex length")?;
    let basename = filename.rsplit('/').next().unwrap_or(filename);
    let ext = basename
        .rfind('.')
        .and_then(|i| basename.get(i..))
        .filter(|v| !v.is_empty())
        .unwrap_or(".jsonl");
    require(
        !ext.chars().any(char::is_control) && !ext.contains('\\'),
        "filename extension is not portable between stores".to_owned(),
    )?;
    Ok(format!("t-{prefix}/{id}{ext}"))
}

pub(super) fn file(row: &Value, from: &str) -> anyhow::Result<(Value, String, String, u64)> {
    let id = text(row, "id")?;
    let _: FileId = id.parse()?;
    let tenant = owner(row)?;
    let spec = if from == "go" {
        row.get("spec").context("file spec missing")?
    } else {
        row
    };
    let name = text(spec, "filename")?;
    require(
        !name.is_empty() && !name.contains('\0'),
        "invalid filename".to_owned(),
    )?;
    if from == "go" {
        require(
            text(spec, "id")? == id,
            "file spec ID disagrees with row".to_owned(),
        )?;
    }
    let size = u64::try_from(number(spec, "bytes")?)?;
    let created = number(spec, "created_at")?;
    require(created >= 0, "negative file creation time".to_owned())?;
    let expires = value(spec, "expires_at");
    require(
        expires.is_null() || expires.as_i64().is_some_and(|n| n >= 0),
        "invalid file expiry".to_owned(),
    )?;
    let key = go_key(tenant, id, name)?;
    let purpose = value(spec, "purpose");
    let _: FilePurpose = serde_json::from_value(purpose.clone())?;
    let converted = if from == "rust" {
        json!({"id":id,"tenant_id":tenant,"expiry":expires.as_i64().unwrap_or(0),"tags":{},"purpose":purpose,
          "spec":{"id":id,"bytes":size,"created_at":created,"expires_at":expires,"filename":name,"object":"file","purpose":purpose,"status":"uploaded"},"status":null})
    } else {
        require(
            row.get("purpose") == spec.get("purpose"),
            "file purpose disagrees with spec".to_owned(),
        )?;
        json!({"id":id,"tenant_id":tenant,"owner_issuer":"trusted-header","owner_subject":tenant,"storage_key":key,
          "filename":name,"purpose":purpose,"state":"ready","bytes":size,"created_at":created,"expires_at":expires,
          "lease_until":0,"claim_token":null,"charge_on_completion":false,"abandon_at":0})
    };
    let from_key = if from == "rust" {
        text(row, "storage_key")?.to_owned()
    } else {
        key.clone()
    };
    Ok((converted, from_key, key, size))
}

pub(super) fn batch(
    row: &Value,
    from: &str,
    files: &BTreeMap<String, String>,
) -> anyhow::Result<Value> {
    let id = text(row, "id")?;
    let _: BatchId = id.parse()?;
    let tenant = owner(row)?;
    let (spec, status) = if from == "go" {
        (
            row.get("spec").context("missing batch spec")?,
            row.get("status").context("missing batch status")?,
        )
    } else {
        (row, row)
    };
    let state = text(status, "status")?;
    let parsed: BatchStatus = serde_json::from_value(json!(state))?;
    require(parsed.is_terminal(), "batch is not terminal".to_owned())?;
    let input = text(spec, "input_file_id")?;
    let _: FileId = input.parse()?;
    let output = value(status, "output_file_id");
    let error = value(status, "error_file_id");
    require(
        [&output, &error]
            .iter()
            .all(|v| v.is_null() || v.is_string()),
        "invalid output/error file ID".into(),
    )?;
    for file in [Some(input), output.as_str(), error.as_str()]
        .into_iter()
        .flatten()
    {
        let _: FileId = file.parse()?;
        if let Some(owner) = files.get(file) {
            require(
                owner == tenant,
                "batch references a different tenant's file".to_owned(),
            )?;
        }
    }
    let metadata = value(spec, "metadata");
    if !metadata.is_null() {
        Metadata::try_from(serde_json::from_value::<BTreeMap<String, String>>(
            metadata.clone(),
        )?)?;
    }
    let usage = value(status, "usage");
    if !usage.is_null() {
        let parsed: BatchUsage = serde_json::from_value(usage.clone())?;
        require(
            parsed.input_tokens.checked_add(parsed.output_tokens) == Some(parsed.total_tokens),
            "inconsistent usage total".to_owned(),
        )?;
        require(
            parsed.total_tokens <= i64::MAX as u64,
            "usage cannot be represented by Go".to_owned(),
        )?;
    }
    let created = number(spec, "created_at")?;
    require(created >= 0, "negative batch creation time".to_owned())?;
    let window = text(spec, "completion_window")?;
    let duration: CompletionWindow = window.parse()?;
    require(duration.seconds() > 0, "invalid completion window".into())?;
    let deadline = created
        .checked_add(i64::try_from(duration.seconds())?)
        .context("deadline overflow")?;
    let mut times = serde_json::Map::new();
    for field in [
        "cancelled_at",
        "cancelling_at",
        "completed_at",
        "expired_at",
        "failed_at",
        "finalizing_at",
        "in_progress_at",
    ] {
        let v = value(status, field);
        require(
            v.is_null() || v.as_i64().is_some_and(|n| n >= created),
            format!("invalid lifecycle timestamp {field}"),
        )?;
        times.insert(field.into(), v);
    }
    let terminal = format!("{state}_at");
    require(
        times.get(&terminal).is_some_and(|v| !v.is_null()),
        "terminal batch lacks its terminal timestamp".to_owned(),
    )?;
    let endpoint = text(spec, "endpoint")?;
    let _: Endpoint = endpoint.parse()?;
    let errors = if from == "go" {
        match status.get("errors").filter(|v| !v.is_null()) {
            Some(errors) => errors
                .get("data")
                .context("invalid Go batch errors")?
                .clone(),
            None => json!([]),
        }
    } else {
        value(row, "errors")
    };
    let parsed_errors: Vec<BatchError> = serde_json::from_value(errors.clone())?;
    require(
        parsed_errors
            .iter()
            .all(|e| e.line.is_none_or(|n| n <= i64::MAX as u64)),
        "error line cannot be represented by Go".into(),
    )?;
    let counts = if from == "go" {
        value(status, "request_counts")
    } else {
        json!({"total":value(row,"total_requests"),"completed":value(row,"completed_requests"),"failed":value(row,"failed_requests")})
    };
    let total = number(&counts, "total")?;
    let completed = number(&counts, "completed")?;
    let failed = number(&counts, "failed")?;
    require(
        total >= 0
            && completed >= 0
            && failed >= 0
            && completed.checked_add(failed).is_some_and(|n| n <= total),
        "invalid request counts".to_owned(),
    )?;
    let supplied_deadline = value(status, "expires_at");
    require(
        supplied_deadline.is_null() || supplied_deadline.as_i64().is_some(),
        "invalid batch deadline".into(),
    )?;
    let expires = status
        .get("expires_at")
        .and_then(Value::as_i64)
        .unwrap_or(deadline);
    require(
        expires >= created,
        "batch deadline before creation".to_owned(),
    )?;
    if from == "rust" {
        let mut info = times;
        for (key, v) in [
            ("status", json!(state)),
            ("output_file_id", output),
            ("error_file_id", error),
            ("expires_at", json!(expires)),
            ("request_counts", counts),
            (
                "errors",
                if errors.as_array().is_some_and(Vec::is_empty) {
                    Value::Null
                } else {
                    json!({"object":"list","data":errors})
                },
            ),
            ("usage", usage),
        ] {
            info.insert(key.into(), v);
        }
        let mut tags = serde_json::Map::new();
        if let Some(seconds) = row.get("output_expires_after").and_then(Value::as_i64) {
            tags.insert(
                "output_expires_after_seconds".into(),
                json!(seconds.to_string()),
            );
            tags.insert("output_expires_after_anchor".into(), json!("created_at"));
        }
        Ok(json!({"id":id,"tenant_id":tenant,"expiry":0,"tags":tags,
            "spec":{"object":"batch","endpoint":endpoint,"input_file_id":input,"completion_window":window,"metadata":metadata,"created_at":created},
            "status":info,"processor_id":null,"priority":deadline.checked_mul(1000000).context("priority overflow")?,"epoch":0,"recovery_attempts":0,"resumable":false,"owner_lease_expires_at":null}))
    } else {
        let retention = row
            .get("tags")
            .and_then(|v| v.get("output_expires_after_seconds"))
            .and_then(Value::as_str)
            .map(str::parse::<i64>)
            .transpose()?;
        if let Some(seconds) = retention {
            FileExpiration::try_from(u32::try_from(seconds)?)?;
            require(
                row.get("tags")
                    .and_then(|v| v.get("output_expires_after_anchor"))
                    .and_then(Value::as_str)
                    == Some("created_at"),
                "unsupported output expiration anchor".into(),
            )?;
        }
        let mut result = times;
        let base = json!({"id":id,"tenant_id":tenant,"owner_issuer":"trusted-header","owner_subject":tenant,
          "endpoint":endpoint,"input_file_id":input,"completion_window":window,"metadata":metadata,"output_expires_after":retention,
          "pass_through_headers":null,"status":state,"output_file_id":output,"error_file_id":error,"errors":errors,
          "total_requests":total,"completed_requests":completed,"failed_requests":failed,"created_at":created,"expires_at":expires,
          "worker_id":null,"epoch":0,"lease_expires_at":null,"traceparent":null,"tracestate":null,"takeovers":0,"usage":usage,
          "last_progress_at":created});
        result.extend(base.as_object().context("batch object")?.clone());
        Ok(Value::Object(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn go_batch() -> Value {
        json!({"id":"batch_01234567-89ab-4def-8123-456789abcdef", "tenant_id":"tenant",
            "tags":{}, "spec":{"input_file_id":"file_01234567-89ab-4def-8123-456789abcdef",
                "created_at":10,"completion_window":"1h30m","endpoint":"/v1/embeddings"},
            "status":{"status":"failed","failed_at":20,"request_counts":{"total":0,"completed":0,"failed":0}}})
    }

    #[test]
    fn validates_public_fields_before_publication() {
        let converted = batch(&go_batch(), "go", &BTreeMap::new()).unwrap();
        assert_eq!(converted["expires_at"], 5410);
        for (field, invalid) in [
            ("output_file_id", json!(17)),
            ("error_file_id", json!("../file")),
            ("expires_at", json!("tomorrow")),
            ("errors", json!({"object":"list"})),
            ("errors", json!({"data":[{"code":"missing_message"}]})),
            (
                "usage",
                json!({"input_tokens":10,"output_tokens":5,"total_tokens":10}),
            ),
        ] {
            let mut row = go_batch();
            row["status"][field] = invalid;
            assert!(batch(&row, "go", &BTreeMap::new()).is_err(), "{field}");
        }
        for (field, invalid) in [
            ("completion_window", json!("0s")),
            ("endpoint", json!("/v1/../private")),
            ("metadata", json!({"key":17})),
        ] {
            let mut row = go_batch();
            row["spec"][field] = invalid;
            assert!(batch(&row, "go", &BTreeMap::new()).is_err(), "{field}");
        }
        let mut row = go_batch();
        row["tags"] =
            json!({"output_expires_after_seconds":"1","output_expires_after_anchor":"created_at"});
        assert!(batch(&row, "go", &BTreeMap::new()).is_err());
    }

    #[test]
    fn validates_file_purpose_and_no_expiration() {
        let mut row = json!({"id":"file-0123456789abcdef0123456789abcdef", "tenant_id":"tenant",
            "storage_key":"private/input", "filename":"input", "bytes":0,"created_at":10,
            "expires_at":null,"purpose":"batch"});
        let (converted, source, destination, _) = file(&row, "rust").unwrap();
        assert_eq!(converted["expiry"], 0);
        assert!(converted["spec"]["expires_at"].is_null());
        assert_eq!(source, "private/input");
        assert!(destination.ends_with(".jsonl"));
        row["purpose"] = json!("unknown");
        assert!(file(&row, "rust").is_err());
    }
}
