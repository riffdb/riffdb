#![forbid(unsafe_code)]
//! Every `riffdb` command a handbook page names must exist in the shipped CLI.
//!
//! The check is offline: each named command path, and each fenced example's
//! complete argument list, is parsed by the real binary with `--help`
//! appended, so an unknown subcommand or flag fails exactly as it would for a
//! reader, without contacting a server or touching the filesystem.
// req: HBK-002

use std::path::Path;
use std::process::{Command, Stdio};

/// One `riffdb` invocation a page names, and how much of it is checked.
#[derive(Debug)]
struct Named {
    arguments: Vec<String>,
    line: String,
}

fn page(relative: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs")
        .join(relative);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{relative}: {error}"))
}

/// Subcommand words of an inline mention, up to the first flag or value.
fn command_words(text: &str) -> Vec<String> {
    text.split_whitespace()
        .take_while(|word| {
            word.bytes()
                .next()
                .is_some_and(|byte| byte.is_ascii_lowercase())
                && word
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        })
        .map(str::to_owned)
        .collect()
}

/// Every `riffdb ...` the page names: inline code spans by command path, and
/// fenced example lines by their full literal argument list.
fn named_commands(markdown: &str) -> Vec<Named> {
    let mut named = Vec::new();
    let mut in_fence = false;
    let mut continued = String::new();
    for raw in markdown.lines() {
        if raw.trim_start().starts_with("```") {
            in_fence = !in_fence;
            continued.clear();
            continue;
        }
        if in_fence {
            let line = raw.trim();
            if let Some(stripped) = line.strip_suffix('\\') {
                continued.push_str(stripped);
                continued.push(' ');
                continue;
            }
            continued.push_str(line);
            let full = std::mem::take(&mut continued);
            let full = full.trim().trim_start_matches("$ ");
            if let Some(rest) = full.strip_prefix("riffdb ") {
                // Placeholders and shell syntax cannot be parsed literally.
                if rest.contains(['<', '>', '|', '$', '"', '\'', '[', '{']) || rest.contains("...")
                {
                    continue;
                }
                let arguments: Vec<String> = rest.split_whitespace().map(str::to_owned).collect();
                if arguments
                    .iter()
                    .any(|word| word == "--version" || word == "-V")
                {
                    continue;
                }
                named.push(Named {
                    arguments,
                    line: full.to_owned(),
                });
            }
            continue;
        }
        let mut rest = raw;
        while let Some(start) = rest.find("`riffdb ") {
            let after = &rest[start + "`riffdb ".len()..];
            let Some(end) = after.find('`') else { break };
            let words = command_words(&after[..end]);
            if !words.is_empty() {
                named.push(Named {
                    arguments: words,
                    line: format!("riffdb {}", &after[..end]),
                });
            }
            rest = &after[end + 1..];
        }
    }
    named
}

/// Every handbook page: each relative `.md` link target in `docs/SUMMARY.md`,
/// which defines the public handbook.
fn handbook_pages() -> Vec<String> {
    let summary = page("SUMMARY.md");
    let mut pages = Vec::new();
    let mut rest = summary.as_str();
    while let Some(start) = rest.find("](") {
        let after = &rest[start + 2..];
        let Some(end) = after.find(')') else { break };
        let target = after[..end].split('#').next().unwrap_or_default();
        if target.ends_with(".md") && !target.contains("://") && !pages.iter().any(|p| p == target)
        {
            pages.push(target.to_owned());
        }
        rest = &after[end + 1..];
    }
    pages
}

/// The `riffdb` invocations of `relative` that the shipped CLI rejects.
fn rejected_commands(relative: &str) -> Vec<String> {
    let named = named_commands(&page(relative));
    assert!(!named.is_empty(), "{relative} names no riffdb command");
    rejected_among(relative, named)
}

fn rejected_among(relative: &str, named: Vec<Named>) -> Vec<String> {
    let root = tempfile::TempDir::new().unwrap();
    named
        .into_iter()
        .filter_map(|named| {
            let output = Command::new(env!("CARGO_BIN_EXE_riffdb"))
                .env_clear()
                .current_dir(root.path())
                .stdin(Stdio::null())
                .args(&named.arguments)
                .arg("--help")
                .output()
                .unwrap();
            (!output.status.success()).then(|| {
                format!(
                    "{relative}: `{}` -> {}",
                    named.line,
                    String::from_utf8_lossy(&output.stderr)
                        .lines()
                        .next()
                        .unwrap_or_default()
                )
            })
        })
        .collect()
}

/// Commands a page names only to say they are not shipped in this release:
/// the release's own `use_control_plane_promotion` refusal carries this
/// remedy as its `fix`, and the error reference marks it not shipped. Each
/// entry must still be named, so a stale entry fails.
const NOT_SHIPPED: &[(&str, &str)] = &[("reference/ERRORS.md", "riffdb cluster promote --target")];

#[test]
fn every_handbook_page_names_only_existing_commands() {
    let pages = handbook_pages();
    assert!(
        pages.len() > 50,
        "SUMMARY.md lists too few pages: {pages:?}"
    );
    let mut checked = 0_usize;
    let mut rejected = Vec::new();
    let mut not_shipped_seen = Vec::new();
    for relative in &pages {
        let named: Vec<Named> = named_commands(&page(relative))
            .into_iter()
            .filter(|named| {
                let excepted = NOT_SHIPPED.contains(&(relative.as_str(), named.line.as_str()));
                if excepted {
                    not_shipped_seen.push((relative.clone(), named.line.clone()));
                }
                !excepted
            })
            .collect();
        if named.is_empty() {
            continue;
        }
        checked += 1;
        rejected.extend(rejected_among(relative, named));
    }
    assert!(checked > 10, "only {checked} handbook pages name a command");
    assert!(rejected.is_empty(), "{rejected:#?}");
    for (relative, line) in NOT_SHIPPED {
        assert!(
            not_shipped_seen
                .iter()
                .any(|(page, named)| page == relative && named == line),
            "stale not-shipped exception {relative}: {line}"
        );
    }
}

#[test]
fn agent_application_quickstart_names_only_existing_commands() {
    let rejected = rejected_commands("getting-started/AGENT-APPLICATION-QUICKSTART.md");
    assert!(rejected.is_empty(), "{rejected:#?}");
}

#[test]
fn local_outbox_archive_page_names_only_existing_commands() {
    let rejected = rejected_commands("operations/LOCAL-OUTBOX-ARCHIVE.md");
    assert!(rejected.is_empty(), "{rejected:#?}");
}

#[test]
fn follower_administration_page_names_only_existing_commands() {
    let rejected = rejected_commands("operations/FOLLOWER-ADMINISTRATION.md");
    assert!(rejected.is_empty(), "{rejected:#?}");
}

#[test]
fn postgresql_comparison_tutorial_names_only_existing_commands() {
    let rejected = rejected_commands("tutorials/POSTGRESQL-COMPARISON.md");
    assert!(rejected.is_empty(), "{rejected:#?}");
}
