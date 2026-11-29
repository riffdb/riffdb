//! The redaction check of committed campaign evidence (END-018).
//!
//! Committed evidence describes machines by specification and slot only. It
//! never carries an address, hostname or DNS name, cloud resource name,
//! zone, project or account, credential or a digest of one, process
//! arguments, home path, or raw log. [`scan`] walks every key and string of
//! a JSON document and names each disclosure class it finds by the path of
//! keys leading to it, never by the disclosed value.

use super::{Finding, FindingCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The most findings one scan reports.
pub const MAX_FINDINGS: usize = 64;
/// The longest string committed evidence may hold.
pub const MAX_STRING: usize = 1024;
/// The deepest nesting a scan descends.
const MAX_DEPTH: usize = 32;

/// What a committed document disclosed.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DisclosureClass {
    /// An IP address, URL, or endpoint.
    Address,
    /// A hostname or DNS name, or a slot field naming something other than a
    /// slot.
    Hostname,
    /// A cloud resource name: an instance, disk, image, or network.
    ResourceName,
    /// A cloud zone or region.
    Zone,
    /// A project, account, or user.
    ProjectOrAccount,
    /// A credential or a digest of one.
    Credential,
    /// Process arguments.
    ProcessArguments,
    /// A raw log line or tool output.
    RawLog,
    /// An absolute home directory path.
    HomePath,
}

/// The class a key alone discloses.
#[must_use]
pub fn classify_key(key: &str) -> Option<DisclosureClass> {
    use DisclosureClass as C;
    let key = key.to_ascii_lowercase();
    let exact = match key.as_str() {
        "address" | "addr" | "ip" | "ipv4" | "ipv6" | "endpoint" | "url" | "uri" => {
            Some(C::Address)
        }
        "host" | "hostname" | "fqdn" | "dns" | "dns_name" | "server_name" => Some(C::Hostname),
        "resource" | "resource_name" | "instance" | "instance_name" | "instance_id"
        | "disk_resource" | "image" | "network" | "subnet" | "vm" => Some(C::ResourceName),
        "zone" | "region" | "location" => Some(C::Zone),
        "project" | "project_id" | "account" | "account_id" | "service_account" | "email"
        | "user" | "username" | "owner" => Some(C::ProjectOrAccount),
        "argv" | "args" | "arguments" | "cmdline" | "command_line" | "command" => {
            Some(C::ProcessArguments)
        }
        "log" | "logs" | "stdout" | "stderr" | "raw_log" | "console" | "output" => Some(C::RawLog),
        "home" | "home_dir" | "home_directory" => Some(C::HomePath),
        _ => None,
    };
    if exact.is_some() {
        return exact;
    }
    let credential = key.split(['_', '-']).any(|segment| {
        matches!(
            segment,
            "credential"
                | "credentials"
                | "token"
                | "password"
                | "passwd"
                | "secret"
                | "bearer"
                | "apikey"
                | "privkey"
        )
    }) || key.contains("private_key")
        || key.contains("ssh_key");
    credential.then_some(C::Credential)
}

/// The class a string value discloses, if any.
#[must_use]
pub fn classify_text(text: &str) -> Option<DisclosureClass> {
    use DisclosureClass as C;
    if text.contains('\n') || text.contains('\r') || text.len() > MAX_STRING {
        return Some(C::RawLog);
    }
    for marker in [
        "riffdbd-ready-v1",
        "riffdbd-test-failure",
        "level=",
        "panicked at",
    ] {
        if text.contains(marker) {
            return Some(C::RawLog);
        }
    }
    if has_iso_timestamp(text) && text.trim().contains(' ') {
        // A timestamped line with anything after its time is a log line.
        return Some(C::RawLog);
    }
    if text.contains("-----BEGIN") || text.contains("PRIVATE KEY") || text.contains("Bearer ") {
        return Some(C::Credential);
    }
    if text.contains("://") {
        return Some(C::Address);
    }
    for home in ["/home/", "/Users/", "/root/"] {
        if text.contains(home) {
            return Some(C::HomePath);
        }
    }
    if text.starts_with("~/") || text.starts_with("/home") {
        return Some(C::HomePath);
    }
    for marker in ["projects/", "accounts/", "organizations/", "arn:"] {
        if text.contains(marker) {
            return Some(C::ProjectOrAccount);
        }
    }
    for marker in ["zones/", "instances/", "/compute/"] {
        if text.contains(marker) {
            return Some(C::ResourceName);
        }
    }
    for token in text.split(|c: char| {
        !(c.is_ascii_alphanumeric() || matches!(c, '.' | ':' | '_' | '-' | '/' | '~' | '@' | '%'))
    }) {
        if let Some(class) = classify_token(token) {
            return Some(class);
        }
    }
    None
}

fn classify_token(token: &str) -> Option<DisclosureClass> {
    use DisclosureClass as C;
    if token.is_empty() {
        return None;
    }
    if token.starts_with("--") && token[2..].starts_with(|c: char| c.is_ascii_alphabetic()) {
        return Some(C::ProcessArguments);
    }
    if token.contains('@') && token.split('@').all(|part| !part.is_empty()) {
        return Some(C::ProjectOrAccount);
    }
    if is_ipv4(token) || is_ipv6(token) {
        return Some(C::Address);
    }
    if token.eq_ignore_ascii_case("localhost") || is_hostname(token) {
        return Some(C::Hostname);
    }
    if is_known_token(token) {
        return Some(C::Credential);
    }
    if is_generic_instance_name(token) || is_aws_resource(token) || is_numeric_resource_id(token) {
        return Some(C::ResourceName);
    }
    if is_project_id(token) {
        return Some(C::ProjectOrAccount);
    }
    if is_zone(token) {
        return Some(C::Zone);
    }
    if looks_like_secret(token) {
        return Some(C::Credential);
    }
    None
}

fn is_ipv4(token: &str) -> bool {
    let token = token.split(':').next().unwrap_or(token);
    let parts = token.split('.').collect::<Vec<_>>();
    parts.len() == 4
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.len() <= 3 && p.bytes().all(|b| b.is_ascii_digit()))
        && parts
            .iter()
            .all(|p| p.parse::<u16>().is_ok_and(|n| n <= 255))
}

fn is_ipv6(token: &str) -> bool {
    let token = token.trim_matches(|c| c == '[' || c == ']');
    token.matches(':').count() >= 2
        && token.len() >= 3
        && token
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
}

/// File extensions a dotted token may end in without being a DNS name.
const EXTENSIONS: &[&str] = &[
    "json", "jsonl", "toml", "md", "rs", "lock", "txt", "yaml", "yml", "sh", "py", "go", "ts",
    "redb", "pem", "html",
];

fn is_hostname(token: &str) -> bool {
    let labels = token.split('.').collect::<Vec<_>>();
    if labels.len() < 2 {
        return false;
    }
    let label_ok = |label: &&str| {
        !label.is_empty()
            && label.len() <= 63
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    if !labels.iter().all(label_ok) {
        return false;
    }
    let last = labels[labels.len() - 1];
    last.len() >= 2
        && last.len() <= 24
        && last.bytes().all(|b| b.is_ascii_alphabetic())
        && !EXTENSIONS.contains(&last.to_ascii_lowercase().as_str())
}

/// The discreet generic instance names of ADR-0386 decision 6 (`test1`).
fn is_generic_instance_name(token: &str) -> bool {
    let lower = token.to_ascii_lowercase();
    ["test", "node", "vm", "instance", "host"]
        .iter()
        .any(|stem| {
            lower
                .strip_prefix(stem)
                .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
        })
}

/// Whether `text` holds an ISO 8601 date-time (`2026-11-28T10:00:00`, or
/// with a space for the `T`).
fn has_iso_timestamp(text: &str) -> bool {
    let bytes = text.as_bytes();
    let digit = |i: usize| bytes.get(i).is_some_and(u8::is_ascii_digit);
    let at = |i: usize, c: u8| bytes.get(i) == Some(&c);
    (0..bytes.len().saturating_sub(18)).any(|i| {
        (0..4).all(|k| digit(i + k))
            && at(i + 4, b'-')
            && digit(i + 5)
            && digit(i + 6)
            && at(i + 7, b'-')
            && digit(i + 8)
            && digit(i + 9)
            && (at(i + 10, b'T') || at(i + 10, b' '))
            && digit(i + 11)
            && digit(i + 12)
            && at(i + 13, b':')
            && digit(i + 14)
            && digit(i + 15)
            && at(i + 16, b':')
            && digit(i + 17)
            && digit(i + 18)
    })
}

/// A token in a provider's documented credential format: GitHub
/// (`ghp_`, `gho_`, `ghu_`, `ghs_`, `ghr_`, `github_pat_`), Slack
/// (`xoxb-`, `xoxp-`, `xoxa-`, `xoxr-`, `xoxs-`), AWS access keys
/// (`AKIA`/`ASIA` and 16 more), and Google API keys (`AIza` and 35 more).
fn is_known_token(token: &str) -> bool {
    let tail = |prefix: &str, min: usize| {
        token.strip_prefix(prefix).is_some_and(|rest| {
            rest.len() >= min
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
    };
    ["ghp_", "gho_", "ghu_", "ghs_", "ghr_"]
        .iter()
        .any(|p| tail(p, 20))
        || tail("github_pat_", 20)
        || ["xoxb-", "xoxp-", "xoxa-", "xoxr-", "xoxs-"]
            .iter()
            .any(|p| tail(p, 10))
        || ["AKIA", "ASIA"].iter().any(|p| {
            token.strip_prefix(p).is_some_and(|rest| {
                rest.len() == 16
                    && rest
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            })
        })
        || token.strip_prefix("AIza").is_some_and(|rest| {
            rest.len() == 35
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        })
}

/// A provider's numeric instance or disk identifier: 16 to 20 digits.
fn is_numeric_resource_id(token: &str) -> bool {
    (16..=20).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_digit())
}

/// A cloud project identifier as providers generate them: three or more
/// lowercase hyphen-joined words, the last of four or more digits
/// (`word-word-123456`).
fn is_project_id(token: &str) -> bool {
    let parts = token.split('-').collect::<Vec<_>>();
    let Some((last, words)) = parts.split_last() else {
        return false;
    };
    parts.len() >= 3
        && (6..=30).contains(&token.len())
        && last.len() >= 4
        && last.bytes().all(|b| b.is_ascii_digit())
        && words.iter().all(|w| {
            !w.is_empty()
                && w.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
        && words[0].starts_with(|c: char| c.is_ascii_lowercase())
}

fn is_aws_resource(token: &str) -> bool {
    ["i-", "vol-", "eni-", "subnet-", "vpc-", "sg-", "ami-"]
        .iter()
        .any(|prefix| {
            token.strip_prefix(prefix).is_some_and(|rest| {
                (8..=17).contains(&rest.len()) && rest.bytes().all(|b| b.is_ascii_hexdigit())
            })
        })
}

/// A Google Cloud zone or region (`us-central1-a`, `europe-west4`) or an
/// AWS zone or region (`us-east-1a`, `eu-west-2`).
fn is_zone(token: &str) -> bool {
    let parts = token.split('-').collect::<Vec<_>>();
    let alpha = |p: &str| !p.is_empty() && p.bytes().all(|b| b.is_ascii_lowercase());
    let gce_region = |a: &str, b: &str| {
        alpha(a)
            && a.len() >= 2
            && b.len() >= 3
            && b.bytes().last().is_some_and(|c| c.is_ascii_digit())
            && {
                let letters = b.trim_end_matches(|c: char| c.is_ascii_digit());
                letters.len() >= 2 && alpha(letters)
            }
    };
    match parts.as_slice() {
        [a, b] => gce_region(a, b),
        [a, b, c] => {
            (gce_region(a, b) && c.len() == 1 && alpha(c))
                || (a.len() == 2
                    && alpha(a)
                    && alpha(b)
                    && b.len() >= 4
                    && c.starts_with(|ch: char| ch.is_ascii_digit())
                    && c.len() <= 2
                    && c[1..].bytes().all(|ch| ch.is_ascii_lowercase()))
        }
        _ => false,
    }
}

/// A long mixed-case alphanumeric run: a bearer token, key, or encoded
/// credential, as opposed to a lowercase hex digest.
fn looks_like_secret(token: &str) -> bool {
    token.len() >= 32
        && token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'+' | b'='))
        && token.bytes().any(|b| b.is_ascii_uppercase())
        && token.bytes().any(|b| b.is_ascii_lowercase())
        && token.bytes().any(|b| b.is_ascii_digit())
}

/// Keys whose value must be a slot or machine name.
const SLOT_KEYS: &[&str] = &["slot", "node", "machine", "from", "to", "target", "primary"];

fn slot_like(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 16
        && text.as_bytes()[0].is_ascii_lowercase()
        && text
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn is_plain_number(value: &Value) -> bool {
    matches!(value, Value::Number(_) | Value::Null | Value::Bool(_))
}

/// Every disclosure in `value`, at most [`MAX_FINDINGS`].
#[must_use]
pub fn scan(value: &Value) -> Vec<Finding> {
    let mut out = Vec::new();
    walk(value, &mut String::new(), 0, &mut out);
    out
}

fn report(out: &mut Vec<Finding>, class: DisclosureClass, path: &str) {
    if out.len() < MAX_FINDINGS {
        out.push(Finding::new(
            FindingCode::Disclosure,
            format!("{class:?} at {}", if path.is_empty() { "/" } else { path }),
        ));
    }
}

fn walk(value: &Value, path: &mut String, depth: usize, out: &mut Vec<Finding>) {
    if depth > MAX_DEPTH {
        report(out, DisclosureClass::RawLog, path);
        return;
    }
    match value {
        Value::Object(map) => {
            for (key, inner) in map {
                let saved = path.len();
                path.push('/');
                path.extend(
                    key.chars()
                        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
                        .take(32),
                );
                if let Some(class) = classify_key(key)
                    && !(class == DisclosureClass::Credential && is_plain_number(inner))
                {
                    // A credential-named key holding a number or nothing (a
                    // read's `token_sequence`) carries no credential.
                    report(out, class, path);
                } else if let Some(class) = classify_text(key) {
                    report(out, class, path);
                } else if SLOT_KEYS.contains(&key.as_str())
                    && let Some(text) = inner.as_str()
                    && !slot_like(text)
                {
                    report(out, DisclosureClass::Hostname, path);
                }
                walk(inner, path, depth + 1, out);
                path.truncate(saved);
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                let saved = path.len();
                path.push('/');
                path.push_str(&index.to_string());
                walk(item, path, depth + 1, out);
                path.truncate(saved);
            }
        }
        Value::String(text) => {
            if let Some(class) = classify_text(text) {
                report(out, class, path);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}
