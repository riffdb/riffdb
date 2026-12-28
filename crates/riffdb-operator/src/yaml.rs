//! Deterministic, zero-dependency YAML renderer for Kubernetes manifests and
//! CustomResourceDefinitions.
//!
//! Serializes `serde_json::Value` into canonical YAML 1.2 with sorted map keys
//! and consistent quoting so committed golden CRD fixtures are byte-for-byte
//! reproducible across platforms without depending on unmaintained YAML crates.

use std::fmt::Write as _;

use serde::Serialize;
use serde_json::Value;

/// Errors emitted while rendering a value to canonical YAML.
#[derive(Debug)]
pub enum YamlRenderError {
    /// Failed to convert the Rust value into a `serde_json::Value`.
    Json(serde_json::Error),
}

impl std::fmt::Display for YamlRenderError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json(error) => {
                write!(formatter, "failed to serialize value to JSON tree: {error}")
            }
        }
    }
}

impl std::error::Error for YamlRenderError {}

/// Renders any serializable value as canonical YAML with sorted object keys.
pub fn to_canonical_yaml<T: Serialize>(value: &T) -> Result<String, YamlRenderError> {
    let json = serde_json::to_value(value).map_err(YamlRenderError::Json)?;
    let mut output = String::with_capacity(4096);
    render_value(&json, 0, &mut output);
    if !output.ends_with('\n') {
        output.push('\n');
    }
    Ok(output)
}

fn render_value(value: &Value, indent: usize, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(flag) => out.push_str(if *flag { "true" } else { "false" }),
        Value::Number(num) => {
            let _ = write!(out, "{num}");
        }
        Value::String(text) => render_string(text, indent, out),
        Value::Array(items) => {
            if items.is_empty() {
                out.push_str("[]");
                return;
            }
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    push_indent(indent, out);
                }
                match item {
                    Value::Object(map) if !map.is_empty() => {
                        out.push_str("- ");
                        render_object(map, indent + 2, out);
                    }
                    Value::Array(inner) if !inner.is_empty() => {
                        out.push_str("-\n");
                        push_indent(indent + 2, out);
                        render_value(item, indent + 2, out);
                    }
                    _ => {
                        out.push_str("- ");
                        render_value(item, indent + 2, out);
                        out.push('\n');
                    }
                }
            }
        }
        Value::Object(map) => {
            if map.is_empty() {
                out.push_str("{}");
                return;
            }
            render_object(map, indent, out);
        }
    }
}

fn render_object(map: &serde_json::Map<String, Value>, indent: usize, out: &mut String) {
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort_unstable();

    for (index, key) in keys.into_iter().enumerate() {
        let Some(val) = map.get(key) else {
            continue;
        };
        if index > 0 {
            push_indent(indent, out);
        }
        render_key(key, out);
        match val {
            Value::Object(child) if !child.is_empty() => {
                out.push_str(":\n");
                push_indent(indent + 2, out);
                render_object(child, indent + 2, out);
            }
            Value::Array(items) if !items.is_empty() => {
                out.push_str(":\n");
                push_indent(indent + 2, out);
                render_value(val, indent + 2, out);
            }
            _ => {
                out.push_str(": ");
                render_value(val, indent + 2, out);
                out.push('\n');
            }
        }
    }
}

fn push_indent(indent: usize, out: &mut String) {
    for _ in 0..indent {
        out.push(' ');
    }
}

fn render_key(key: &str, out: &mut String) {
    if is_safe_plain_key(key) {
        out.push_str(key);
    } else {
        render_quoted_string(key, out);
    }
}

fn render_string(text: &str, indent: usize, out: &mut String) {
    if text.contains('\n') && !text.chars().any(|ch| ch.is_control() && ch != '\n') {
        if text.ends_with('\n') {
            out.push_str("|\n");
        } else {
            out.push_str("|-\n");
        }
        let body = text.strip_suffix('\n').unwrap_or(text);
        let lines: Vec<&str> = body.split('\n').collect();
        for (index, line) in lines.iter().enumerate() {
            if !line.is_empty() {
                push_indent(indent, out);
                out.push_str(line);
            }
            if index + 1 < lines.len() {
                out.push('\n');
            }
        }
        return;
    }

    if is_safe_plain_scalar(text) {
        out.push_str(text);
    } else {
        render_quoted_string(text, out);
    }
}

fn is_safe_plain_key(key: &str) -> bool {
    !key.is_empty()
        && !is_yaml_reserved_word(key)
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
        && !key.starts_with('-')
        && !key.bytes().all(|b| b.is_ascii_digit())
}

fn is_safe_plain_scalar(text: &str) -> bool {
    if text.is_empty()
        || text != text.trim()
        || is_yaml_reserved_word(text)
        || text.starts_with([
            '-', '?', ':', ',', '[', ']', '{', '}', '#', '&', '*', '!', '|', '>', '\'', '"', '%',
            '@', '`',
        ])
        || text.contains(": ")
        || text.contains(" #")
        || text.ends_with(':')
        || text
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '"' | '\'' | '\\'))
    {
        return false;
    }
    if text.parse::<f64>().is_ok() {
        return false;
    }
    true
}

fn is_yaml_reserved_word(text: &str) -> bool {
    matches!(
        text.to_ascii_lowercase().as_str(),
        "null"
            | "~"
            | "true"
            | "false"
            | "yes"
            | "no"
            | "on"
            | "off"
            | "y"
            | "n"
            | ".nan"
            | ".inf"
            | "-.inf"
            | "+.inf"
    )
}

fn render_quoted_string(text: &str, out: &mut String) {
    out.push('"');
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_yaml_sorts_keys_and_quotes_reserved_scalars() {
        let input = serde_json::json!({
            "z": "true",
            "a": ["one", "2", "null"],
            "m": { "b": 42, "a": true }
        });
        let rendered = to_canonical_yaml(&input).expect("render yaml");
        assert_eq!(
            rendered,
            "a:\n  - one\n  - \"2\"\n  - \"null\"\nm:\n  a: true\n  b: 42\nz: \"true\"\n"
        );
    }
}
