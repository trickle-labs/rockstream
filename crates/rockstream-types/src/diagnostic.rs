//! Bounded runtime diagnostics shared by every public renderer.

use crate::error_code::{ErrorCode, ErrorDescriptor};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;
use uuid::Uuid;

pub const MAX_DIAGNOSTIC_CONTEXT_ENTRIES: usize = 32;
pub const MAX_DIAGNOSTIC_CONTEXT_KEY_BYTES: usize = 64;
pub const MAX_DIAGNOSTIC_CONTEXT_VALUE_BYTES: usize = 1_024;
pub const MAX_DIAGNOSTIC_CONTEXT_BYTES: usize = 8 * 1_024;
pub const MAX_DIAGNOSTIC_OCCURRENCES: usize = 256;
pub const MAX_DIAGNOSTIC_BUNDLE_OCCURRENCES: usize = 256;
pub const MAX_DIAGNOSTIC_BUNDLE_BYTES: usize = 10 * 1_024 * 1_024;

static CONTEXT_REJECTED: AtomicU64 = AtomicU64::new(0);
static OCCURRENCES_EVICTED: AtomicU64 = AtomicU64::new(0);

/// Snapshot of bounded diagnostic counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticMetrics {
    pub diagnostic_context_rejected_total: u64,
    pub diagnostic_occurrences_evicted_total: u64,
    pub rockstream_diagnostic_occurrences_retained: usize,
}

/// Context admission failure. Oversized values are redacted and truncated; keys,
/// entry count, and total context size are rejected before storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiagnosticContextError {
    TooManyEntries,
    KeyTooLong { bytes: usize },
    ContextTooLarge,
}

impl fmt::Display for DiagnosticContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooManyEntries => write!(f, "diagnostic context entry limit exceeded"),
            Self::KeyTooLong { bytes } => write!(f, "diagnostic context key is {bytes} bytes"),
            Self::ContextTooLarge => write!(f, "diagnostic context byte limit exceeded"),
        }
    }
}

impl std::error::Error for DiagnosticContextError {}

/// One public runtime failure with a catalog-backed descriptor and bounded safe context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticOccurrence {
    pub code: ErrorCode,
    pub correlation_id: Uuid,
    pub message: String,
    pub context: BTreeMap<String, String>,
    #[serde(with = "duration_millis")]
    pub retry_after: Option<Duration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<Box<DiagnosticOccurrence>>,
}

impl DiagnosticOccurrence {
    /// Construct an occurrence from a catalog code and safe context values.
    pub fn new(
        code: ErrorCode,
        correlation_id: Uuid,
        context: impl IntoIterator<Item = (String, String)>,
        retry_after: Option<Duration>,
        cause: Option<DiagnosticOccurrence>,
    ) -> Result<Self, DiagnosticContextError> {
        let context = sanitize_context(context)?;
        let message = catalog_message(code, &context);
        Ok(Self {
            code,
            correlation_id,
            message,
            context,
            retry_after,
            cause: cause.map(|mut cause| {
                cause.cause = None;
                Box::new(cause)
            }),
        })
    }

    pub fn descriptor(&self) -> Option<&'static ErrorDescriptor> {
        ErrorDescriptor::lookup(self.code)
    }

    pub fn retry_after_ms(&self) -> Option<u64> {
        self.retry_after
            .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
    }

    /// Re-sanitize values before a renderer publishes them.
    pub fn redacted(&self) -> Self {
        self.redacted_with_count().0
    }

    /// Return the sanitized occurrence and the number of redaction markers added.
    pub fn redacted_with_count(&self) -> (Self, usize) {
        let (context, mut redaction_count) = match sanitize_context(self.context.clone()) {
            Ok(context) => (
                context,
                self.context
                    .values()
                    .map(|value| redact_secrets_with_count(value).1)
                    .sum(),
            ),
            Err(_) => (BTreeMap::new(), 0),
        };
        let mut redacted = self.clone();
        redacted.context = context.clone();
        redacted.message = catalog_message(self.code, &context);
        redacted.cause = self.cause.as_ref().map(|cause| {
            let (cause, count) = cause.redacted_with_count();
            redaction_count += count;
            Box::new(cause)
        });
        (redacted, redaction_count)
    }

    /// Keep only catalog metadata for a support artifact.
    ///
    /// Diagnostic context can contain SQL literals, business data, or raw
    /// connector payloads, so support artifacts omit it instead of trying to
    /// infer whether each arbitrary value is safe to export.
    pub fn sanitized_for_support(&self) -> (Self, usize) {
        fn clear_context(occurrence: &mut DiagnosticOccurrence) {
            occurrence.context.clear();
            occurrence.message = catalog_message(occurrence.code, &occurrence.context);
            if let Some(cause) = occurrence.cause.as_deref_mut() {
                clear_context(cause);
            }
        }

        let (mut occurrence, redaction_count) = self.redacted_with_count();
        clear_context(&mut occurrence);
        (occurrence, redaction_count)
    }

    pub fn render_text(&self) -> String {
        let occurrence = self.redacted();
        let descriptor = occurrence.descriptor();
        let mut fields = vec![format!("correlation_id={}", occurrence.correlation_id)];
        if let Some(retry_after_ms) = occurrence.retry_after_ms() {
            fields.push(format!("retry_after_ms={retry_after_ms}"));
        }
        if !occurrence.context.is_empty() {
            fields.push(format!(
                "context={}",
                occurrence
                    .context
                    .iter()
                    .map(|(key, value)| format!("{key}={value}"))
                    .collect::<Vec<_>>()
                    .join(",")
            ));
        }
        format!(
            "[{}] {}: {} ({}) next_steps: {}",
            occurrence.code,
            descriptor
                .map(|value| value.key.as_str())
                .unwrap_or("unknown"),
            occurrence.message,
            fields.join(" "),
            descriptor
                .map(|value| value.default_next_steps.as_str())
                .unwrap_or("Check the diagnostic code and retry.")
        )
    }

    pub fn render_json(&self) -> String {
        serde_json::to_string(&self.redacted()).unwrap_or_else(|_| "{}".to_string())
    }
}

/// Bounded process-local journal of recent runtime occurrences.
#[derive(Debug, Default)]
pub struct DiagnosticJournal {
    occurrences: VecDeque<DiagnosticOccurrence>,
}

impl DiagnosticJournal {
    pub fn new() -> Self {
        Self {
            occurrences: VecDeque::with_capacity(MAX_DIAGNOSTIC_OCCURRENCES),
        }
    }

    pub fn record(&mut self, occurrence: DiagnosticOccurrence) {
        if self.occurrences.len() == MAX_DIAGNOSTIC_OCCURRENCES {
            self.occurrences.pop_front();
            OCCURRENCES_EVICTED.fetch_add(1, Ordering::Relaxed);
        }
        self.occurrences.push_back(occurrence.redacted());
    }

    pub fn recent(&self, limit: usize) -> Vec<DiagnosticOccurrence> {
        self.occurrences
            .iter()
            .rev()
            .take(limit.min(MAX_DIAGNOSTIC_OCCURRENCES))
            .cloned()
            .collect()
    }

    pub fn by_code(&self, code: ErrorCode) -> Vec<DiagnosticOccurrence> {
        self.recent(MAX_DIAGNOSTIC_OCCURRENCES)
            .into_iter()
            .filter(|occurrence| occurrence.code == code)
            .collect()
    }

    pub fn by_correlation_id(&self, correlation_id: Uuid) -> Option<DiagnosticOccurrence> {
        self.occurrences
            .iter()
            .rev()
            .find(|occurrence| occurrence.correlation_id == correlation_id)
            .cloned()
    }

    pub fn len(&self) -> usize {
        self.occurrences.len()
    }

    pub fn is_empty(&self) -> bool {
        self.occurrences.is_empty()
    }

    pub fn clear(&mut self) {
        self.occurrences.clear();
    }
}

static GLOBAL_JOURNAL: OnceLock<Mutex<DiagnosticJournal>> = OnceLock::new();

pub fn global_diagnostic_journal() -> &'static Mutex<DiagnosticJournal> {
    GLOBAL_JOURNAL.get_or_init(|| Mutex::new(DiagnosticJournal::new()))
}

pub fn record_diagnostic(occurrence: DiagnosticOccurrence) {
    global_diagnostic_journal().lock().record(occurrence);
}

pub fn diagnostic_metrics() -> DiagnosticMetrics {
    DiagnosticMetrics {
        diagnostic_context_rejected_total: CONTEXT_REJECTED.load(Ordering::Relaxed),
        diagnostic_occurrences_evicted_total: OCCURRENCES_EVICTED.load(Ordering::Relaxed),
        rockstream_diagnostic_occurrences_retained: global_diagnostic_journal().lock().len(),
    }
}

pub fn redact_secrets(input: &str) -> String {
    redact_secrets_with_count(input).0
}

/// Return the sanitized value and the number of redaction markers added.
pub fn redact_secrets_with_count(input: &str) -> (String, usize) {
    let trimmed = input.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        if let Ok(mut value) = serde_json::from_str::<serde_json::Value>(input) {
            let count = redact_json_value(&mut value);
            return (
                serde_json::to_string(&value).expect("JSON values are serializable"),
                count,
            );
        }
    }

    let redacted = redact_secrets_text(input);
    let count = count_redaction_markers(input, &redacted);
    (redacted, count)
}

fn redact_json_value(value: &mut serde_json::Value) -> usize {
    match value {
        serde_json::Value::Object(entries) => {
            let mut count = 0;
            for (key, value) in entries {
                if is_sensitive_json_key(key) {
                    if !matches!(value, serde_json::Value::String(value) if value == "[REDACTED]" || value == "[REDACTED_PRIVATE_KEY_MATERIAL]")
                    {
                        count += 1;
                    }
                    *value = serde_json::Value::String("[REDACTED]".to_string());
                } else {
                    count += redact_json_value(value);
                }
            }
            count
        }
        serde_json::Value::Array(values) => values.iter_mut().map(redact_json_value).sum(),
        serde_json::Value::String(value) => {
            let redacted = redact_secrets_text(value);
            let count = count_redaction_markers(value, &redacted);
            *value = redacted;
            count
        }
        _ => 0,
    }
}

fn is_sensitive_json_key(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    let normalized = key.replace(['_', '-', ' '], "");
    [
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        "api-key",
        "apikey",
        "authorization",
        "private_key",
        "private-key",
        "privatekey",
        "credential",
    ]
    .iter()
    .any(|sensitive| key.contains(sensitive))
        || matches!(normalized.as_str(), "key" | "keys" | "kek" | "dek")
        || normalized.ends_with("key")
        || normalized.contains("keymaterial")
}

fn redact_secrets_text(input: &str) -> String {
    if input.contains("-----BEGIN") || contains_encoded_private_key(input) {
        return "[REDACTED_PRIVATE_KEY_MATERIAL]".to_string();
    }
    if contains_compact_jwt(input) {
        return "[REDACTED]".to_string();
    }
    let mut output = input.to_string();
    for key in [
        "password",
        "passwd",
        "secret",
        "token",
        "api_key",
        "api-key",
        "apikey",
        "authorization",
        "private_key",
        "private-key",
        "privatekey",
        "private key",
        "secret_key",
        "secret-key",
        "encryption_key",
        "encryption-key",
        "signing_key",
        "signing-key",
        "wrapping_key",
        "wrapping-key",
        "key_material",
        "key-material",
        "kek",
        "dek",
        "credential",
        "credentials",
    ] {
        output = redact_assignment(&output, key);
    }
    output = redact_auth_scheme(&output, "bearer");
    output = redact_auth_scheme(&output, "basic");
    output = redact_auth_scheme(&output, "token");
    output = redact_url_credentials(&output);
    output
}

fn contains_compact_jwt(input: &str) -> bool {
    input
        .split(|character: char| {
            !character.is_ascii_alphanumeric() && !matches!(character, '_' | '-' | '.')
        })
        .any(|candidate| {
            compact_jwt(candidate) || candidate.strip_suffix('.').is_some_and(compact_jwt)
        })
}

fn compact_jwt(candidate: &str) -> bool {
    let mut segments = candidate.split('.');
    let (Some(header), Some(payload), Some(signature), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return false;
    };
    if header.is_empty() || payload.is_empty() {
        return false;
    }
    let (Ok(header), Ok(payload)) = (
        URL_SAFE_NO_PAD.decode(header),
        URL_SAFE_NO_PAD.decode(payload),
    ) else {
        return false;
    };
    let (Ok(header), Ok(payload)) = (
        serde_json::from_slice::<serde_json::Value>(&header),
        serde_json::from_slice::<serde_json::Value>(&payload),
    ) else {
        return false;
    };
    header
        .get("alg")
        .and_then(serde_json::Value::as_str)
        .is_some()
        && payload.is_object()
        && (signature.is_empty() || URL_SAFE_NO_PAD.decode(signature).is_ok())
}

fn contains_encoded_private_key(input: &str) -> bool {
    input
        .split(|character: char| {
            !character.is_ascii_alphanumeric() && !matches!(character, '+' | '/')
        })
        .any(|candidate| {
            if candidate.len() < 40 {
                return false;
            }

            let mut decoded = [0; 64];
            let mut reader = base64::read::DecoderReader::new(
                candidate.as_bytes(),
                &base64::engine::general_purpose::STANDARD_NO_PAD,
            );
            let Ok(len) = std::io::Read::read(&mut reader, &mut decoded) else {
                return false;
            };
            let decoded = &decoded[..len];
            decoded
                .windows(b"-----BEGIN ".len())
                .any(|window| window == b"-----BEGIN ")
                && decoded
                    .windows(b"PRIVATE KEY-----".len())
                    .any(|window| window == b"PRIVATE KEY-----")
        })
}

fn count_redaction_markers(input: &str, redacted: &str) -> usize {
    if input.contains("-----BEGIN")
        || contains_encoded_private_key(input)
        || contains_compact_jwt(input)
    {
        1
    } else {
        redacted
            .matches("[REDACTED]")
            .count()
            .saturating_sub(input.matches("[REDACTED]").count())
    }
}

fn sanitize_context(
    entries: impl IntoIterator<Item = (String, String)>,
) -> Result<BTreeMap<String, String>, DiagnosticContextError> {
    let mut context = BTreeMap::new();
    for (key, value) in entries {
        if context.len() == MAX_DIAGNOSTIC_CONTEXT_ENTRIES && !context.contains_key(&key) {
            CONTEXT_REJECTED.fetch_add(1, Ordering::Relaxed);
            return Err(DiagnosticContextError::TooManyEntries);
        }
        if key.len() > MAX_DIAGNOSTIC_CONTEXT_KEY_BYTES {
            CONTEXT_REJECTED.fetch_add(1, Ordering::Relaxed);
            return Err(DiagnosticContextError::KeyTooLong { bytes: key.len() });
        }
        let value = truncate_bytes(&redact_secrets(&value), MAX_DIAGNOSTIC_CONTEXT_VALUE_BYTES);
        let existing = context.insert(key.clone(), value);
        let total_bytes: usize = context
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        if total_bytes > MAX_DIAGNOSTIC_CONTEXT_BYTES {
            if let Some(existing) = existing {
                context.insert(key, existing);
            } else {
                context.remove(&key);
            }
            CONTEXT_REJECTED.fetch_add(1, Ordering::Relaxed);
            return Err(DiagnosticContextError::ContextTooLarge);
        }
    }
    Ok(context)
}

fn catalog_message(code: ErrorCode, context: &BTreeMap<String, String>) -> String {
    let title = ErrorDescriptor::lookup(code)
        .map(|descriptor| descriptor.title.as_str())
        .unwrap_or("Unknown error");
    if context.is_empty() {
        title.to_string()
    } else {
        format!(
            "{title} ({})",
            context
                .iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

fn redact_assignment(input: &str, key: &str) -> String {
    let mut output = input.to_string();
    let mut offset = 0;
    loop {
        let lower = output.to_ascii_lowercase();
        let Some(relative) = lower[offset..].find(key) else {
            break;
        };
        let start = offset + relative;
        let after_key = start + key.len();
        let mut separator_start = after_key;
        let mut quoted_key = false;
        while let Some(character) = output[separator_start..].chars().next() {
            if !character.is_whitespace() {
                break;
            }
            separator_start += character.len_utf8();
        }
        if let Some(key_quote @ ('"' | '\'')) = output[separator_start..].chars().next() {
            if output[..start].ends_with(key_quote) {
                quoted_key = true;
                separator_start += key_quote.len_utf8();
                while let Some(character) = output[separator_start..].chars().next() {
                    if !character.is_whitespace() {
                        break;
                    }
                    separator_start += character.len_utf8();
                }
            }
        }
        let Some(separator) = output[separator_start..].chars().next() else {
            offset = after_key;
            continue;
        };
        if !matches!(separator, '=' | ':') {
            offset = after_key;
            continue;
        }
        let mut value_start = separator_start + separator.len_utf8();
        while let Some(character) = output[value_start..].chars().next() {
            if !character.is_whitespace() {
                break;
            }
            value_start += character.len_utf8();
        }
        let mut value_end = if let Some(quote @ ('"' | '\'')) = output[value_start..].chars().next()
        {
            let content_start = value_start + quote.len_utf8();
            let mut escaped = false;
            output[content_start..]
                .char_indices()
                .find_map(|(relative, character)| {
                    if escaped {
                        escaped = false;
                    } else if character == '\\' {
                        escaped = true;
                    } else if character == quote {
                        return Some(content_start + relative + character.len_utf8());
                    }
                    None
                })
                .unwrap_or(output.len())
        } else {
            output[value_start..]
                .find(|character: char| {
                    character.is_whitespace() || matches!(character, ',' | ';' | '&')
                })
                .map(|end| value_start + end)
                .unwrap_or(output.len())
        };
        if key == "authorization" {
            let value = output[value_start..].to_ascii_lowercase();
            if ["bearer ", "basic ", "token "]
                .iter()
                .any(|scheme| value.starts_with(scheme))
            {
                offset = value_end;
                continue;
            }
        }
        if quoted_key {
            if let Some(value_quote @ ('"' | '\'')) = output[value_start..].chars().next() {
                let quote_len = value_quote.len_utf8();
                if value_end >= value_start + 2 * quote_len
                    && output[value_end - quote_len..value_end].starts_with(value_quote)
                {
                    value_start += quote_len;
                    value_end -= quote_len;
                }
            }
        }
        output.replace_range(value_start..value_end, "[REDACTED]");
        offset = value_start + "[REDACTED]".len();
    }
    output
}

fn redact_auth_scheme(input: &str, scheme: &str) -> String {
    let marker = format!("{scheme} ");
    let mut output = input.to_string();
    let mut offset = 0;
    loop {
        let lower = output.to_ascii_lowercase();
        let Some(relative) = lower[offset..].find(&marker) else {
            break;
        };
        let start = offset + relative;
        let mut value_start = start + marker.len();
        while let Some(character) = output[value_start..].chars().next() {
            if !character.is_whitespace() {
                break;
            }
            value_start += character.len_utf8();
        }
        if matches!(output[value_start..].chars().next(), Some('=') | Some(':')) {
            offset = value_start;
            continue;
        }
        let value_end = output[value_start..]
            .find(char::is_whitespace)
            .map(|end| value_start + end)
            .unwrap_or(output.len());
        output.replace_range(value_start..value_end, "[REDACTED]");
        offset = value_start + "[REDACTED]".len();
    }
    output
}

fn redact_url_credentials(input: &str) -> String {
    let mut output = input.to_string();
    let mut offset = 0;
    while let Some(scheme_relative) = output[offset..].find("://") {
        let authority_start = offset + scheme_relative + 3;
        let Some(at_relative) = output[authority_start..].find('@') else {
            break;
        };
        let at = authority_start + at_relative;
        let Some(colon_relative) = output[authority_start..at].find(':') else {
            offset = at + 1;
            continue;
        };
        let colon = authority_start + colon_relative;
        output.replace_range(colon + 1..at, "[REDACTED]");
        offset = colon + 1 + "[REDACTED]".len();
    }
    output
}

fn truncate_bytes(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let suffix = "[TRUNCATED]";
    let end = max_bytes.saturating_sub(suffix.len());
    let mut boundary = end.min(input.len());
    while boundary > 0 && !input.is_char_boundary(boundary) {
        boundary -= 1;
    }
    format!("{}{}", &input[..boundary], suffix)
}

mod duration_millis {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::time::Duration;

    pub fn serialize<S>(value: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        value
            .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
            .serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<u64>::deserialize(deserializer).map(|value| value.map(Duration::from_millis))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error_code::{RS_2004, RS_2018};
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use base64::Engine as _;

    fn correlation_id() -> Uuid {
        Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap()
    }

    #[test]
    fn occurrence_serializes_catalog_message_and_ordered_context() {
        let occurrence = DiagnosticOccurrence::new(
            RS_2018,
            correlation_id(),
            [
                ("view".to_string(), "orders_mv".to_string()),
                ("age_ms".to_string(), "42".to_string()),
            ],
            Some(Duration::from_millis(1500)),
            None,
        )
        .unwrap();
        assert_eq!(occurrence.descriptor().unwrap().code, RS_2018);
        assert_eq!(
            serde_json::to_string(&occurrence).unwrap(),
            r#"{"code":"RS-2018","correlation_id":"11111111-1111-4111-8111-111111111111","message":"Published frontier exceeded the session max_staleness bound; query proceeded (age_ms=42, view=orders_mv)","context":{"age_ms":"42","view":"orders_mv"},"retry_after":1500}"#
        );
    }

    #[test]
    fn causal_occurrence_is_one_direct_nested_record() {
        let cause = DiagnosticOccurrence::new(RS_2018, correlation_id(), [], None, None).unwrap();
        let occurrence = DiagnosticOccurrence::new(
            RS_2004,
            Uuid::parse_str("22222222-2222-4222-8222-222222222222").unwrap(),
            [],
            None,
            Some(cause),
        )
        .unwrap();
        assert_eq!(occurrence.cause.as_ref().unwrap().code, RS_2018);
        assert_eq!(occurrence.cause.as_ref().unwrap().cause, None);
    }

    #[test]
    fn redaction_covers_assignments_bearer_urls_and_truncation() {
        let input = "password=secret bearer token https://user:pass@example.test/api";
        assert_eq!(
            redact_secrets(input),
            "password=[REDACTED] bearer [REDACTED] https://user:[REDACTED]@example.test/api"
        );
        assert_eq!(
            redact_secrets(r#"token = "fixture secret value" and api_key : 'fixture key'"#),
            "token = [REDACTED] and api_key : [REDACTED]"
        );
        assert_eq!(
            redact_secrets(
                "private_key=fixture-key private-key=hyphen-key privatekey=camel-key private key=spaced-key authorization=fixture-auth"
            ),
            "private_key=[REDACTED] private-key=[REDACTED] privatekey=[REDACTED] private key=[REDACTED] authorization=[REDACTED]"
        );
        assert_eq!(
            redact_secrets(r#"'private-key':'fixture-key'"#),
            r#"'private-key':'[REDACTED]'"#
        );
        assert_eq!(
            redact_secrets(
                "private_key=-----BEGIN PRIVATE KEY-----\nfixture key material\n-----END PRIVATE KEY-----"
            ),
            "[REDACTED_PRIVATE_KEY_MATERIAL]"
        );
        let encoded_private_key = BASE64_STANDARD
            .encode("-----BEGIN PRIVATE KEY-----\nfixture key material\n-----END PRIVATE KEY-----");
        assert_eq!(
            redact_secrets(&format!("upstream diagnostic: {encoded_private_key}")),
            "[REDACTED_PRIVATE_KEY_MATERIAL]"
        );
        let unlabelled_jwt = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.c2lnbmF0dXJl";
        assert_eq!(
            redact_secrets(&format!("upstream diagnostic: {unlabelled_jwt}")),
            "[REDACTED]"
        );
        assert_eq!(
            redact_secrets_with_count(&format!("upstream diagnostic: {unlabelled_jwt}")),
            ("[REDACTED]".to_string(), 1)
        );
        assert_eq!(redact_secrets("version 1.2.3"), "version 1.2.3");
        assert_eq!(
            redact_secrets_with_count(
                r#"{"token":"fixture-token","password": "fixture password"}"#
            ),
            (
                r#"{"password":"[REDACTED]","token":"[REDACTED]"}"#.to_string(),
                2
            )
        );
        assert_eq!(
            redact_secrets_with_count(
                r#"{"token":{"first":"fixture-token","second":"fixture-secret"}}"#
            ),
            (r#"{"token":"[REDACTED]"}"#.to_string(), 1)
        );
        assert_eq!(
            redact_secrets_with_count(
                r#"{"Authorization":"Bearer fixture-token","private_key":"fixture-key"}"#
            ),
            (
                r#"{"Authorization":"[REDACTED]","private_key":"[REDACTED]"}"#.to_string(),
                2
            )
        );
        assert_eq!(
            redact_secrets_with_count(
                r#"{"key":"fixture-key","signing_key":"fixture-signing-key","credential":"fixture-credential","kek":"fixture-kek","dek":"fixture-dek"}"#
            ),
            (
                r#"{"credential":"[REDACTED]","dek":"[REDACTED]","kek":"[REDACTED]","key":"[REDACTED]","signing_key":"[REDACTED]"}"#.to_string(),
                5
            )
        );
        assert_eq!(
            redact_secrets("Authorization: Basic dXNlcjpwYXNz"),
            "Authorization: Basic [REDACTED]"
        );
        assert_eq!(
            redact_secrets("X-API-Key: fixture-api-key"),
            "X-API-Key: [REDACTED]"
        );
        assert_eq!(
            redact_secrets("Authorization: token fixture-token"),
            "Authorization: token [REDACTED]"
        );
        assert_eq!(
            redact_secrets_with_count("token=fixture-token password=fixture-password"),
            ("token=[REDACTED] password=[REDACTED]".to_string(), 2)
        );
        let value = "x".repeat(MAX_DIAGNOSTIC_CONTEXT_VALUE_BYTES + 10);
        assert_eq!(
            truncate_bytes(&value, MAX_DIAGNOSTIC_CONTEXT_VALUE_BYTES).len(),
            MAX_DIAGNOSTIC_CONTEXT_VALUE_BYTES
        );
    }

    #[test]
    fn occurrence_redaction_counts_secret_values_in_context() {
        let mut occurrence = DiagnosticOccurrence::new(
            RS_2018,
            correlation_id(),
            [],
            Some(Duration::from_millis(1500)),
            None,
        )
        .unwrap();
        let encoded_private_key = BASE64_STANDARD
            .encode("-----BEGIN PRIVATE KEY-----\nfixture key material\n-----END PRIVATE KEY-----");
        occurrence.context.insert(
            "detail".to_string(),
            format!("upstream diagnostic: {encoded_private_key}"),
        );

        let (redacted, count) = occurrence.redacted_with_count();
        assert_eq!(count, 1);
        assert_eq!(
            redacted.context.get("detail").map(String::as_str),
            Some("[REDACTED_PRIVATE_KEY_MATERIAL]")
        );
        assert_eq!(
            occurrence.render_json(),
            r#"{"code":"RS-2018","correlation_id":"11111111-1111-4111-8111-111111111111","message":"Published frontier exceeded the session max_staleness bound; query proceeded (detail=[REDACTED_PRIVATE_KEY_MATERIAL])","context":{"detail":"[REDACTED_PRIVATE_KEY_MATERIAL]"},"retry_after":1500}"#
        );
    }
}
