// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
//! `OBL-0428-11`: proves `docs/security/ROW-SECURITY.md`'s hidden classes,
//! observable channels, and accepted inferences equal the harness registries.

use std::fs;
use std::path::Path;

use crate::TestResult;
use crate::registries::{ACCEPTED_INFERENCES, HIDDEN_DATA_CLASSES, OBSERVABLE_CHANNELS};

fn extract_section<'a>(markdown: &'a str, heading: &str) -> TestResult<&'a str> {
    let needle = format!("## {heading}\n");
    let (_, after) = markdown
        .split_once(&needle)
        .ok_or_else(|| format!("missing section `{heading}` in docs/security/ROW-SECURITY.md"))?;
    let end = after.find("\n## ").unwrap_or(after.len());
    Ok(&after[..end])
}

fn parse_markdown_bullets(section: &str) -> Vec<String> {
    let mut items = Vec::new();
    let mut current: Option<String> = None;
    for raw_line in section.lines() {
        let trimmed = raw_line.trim();
        if let Some(rest) = raw_line.strip_prefix("- ") {
            if let Some(prev) = current.take() {
                items.push(prev);
            }
            current = Some(rest.trim().to_owned());
        } else if raw_line.starts_with("  ") && !trimmed.is_empty() {
            if let Some(buf) = current.as_mut() {
                buf.push(' ');
                buf.push_str(trimmed);
            }
        } else if trimmed.is_empty()
            && let Some(prev) = current.take()
        {
            items.push(prev);
        }
    }
    if let Some(prev) = current.take() {
        items.push(prev);
    }
    items
}

fn parse_numbered_inference_titles(section: &str) -> TestResult<Vec<String>> {
    let mut titles = Vec::new();
    for raw_line in section.lines() {
        let Some((num_part, rest)) = raw_line.split_once(". ") else {
            continue;
        };
        if num_part.is_empty() || !num_part.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let rest = rest.trim_start();
        let after_open = rest
            .strip_prefix("**")
            .ok_or_else(|| format!("expected bold title on numbered inference line: {raw_line}"))?;
        let (title, _) = after_open.split_once("**").ok_or_else(|| {
            format!("unterminated bold title on numbered inference line: {raw_line}")
        })?;
        titles.push(title.trim_end_matches('.').to_owned());
    }
    Ok(titles)
}

// req: RAP-006, RAP-007, RAP-008, RAP-011, RAP-018
pub(crate) fn the_threat_model_page_lists_exactly_the_registered_inferences(
    repo_root: &Path,
) -> TestResult<()> {
    let path = repo_root.join("docs/security/ROW-SECURITY.md");
    let markdown = fs::read_to_string(&path)?;

    let hidden_section = extract_section(&markdown, "Hidden data")?;
    let hidden_items = parse_markdown_bullets(hidden_section);
    let expected_hidden: Vec<String> = HIDDEN_DATA_CLASSES
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    if hidden_items != expected_hidden {
        return Err(format!(
            "docs/security/ROW-SECURITY.md `Hidden data` classes drifted from harness registry:\n  doc:      {hidden_items:#?}\n  registry: {expected_hidden:#?}"
        )
        .into());
    }

    let channels_section = extract_section(&markdown, "Observable answers")?;
    let channel_items = parse_markdown_bullets(channels_section);
    let expected_channels: Vec<String> = OBSERVABLE_CHANNELS
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    if channel_items != expected_channels {
        return Err(format!(
            "docs/security/ROW-SECURITY.md `Observable answers` channels drifted from harness registry:\n  doc:      {channel_items:#?}\n  registry: {expected_channels:#?}"
        )
        .into());
    }

    let inferences_section = extract_section(&markdown, "Accepted inferences")?;
    let inference_titles = parse_numbered_inference_titles(inferences_section)?;
    let expected_inferences: Vec<String> = ACCEPTED_INFERENCES
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
    if inference_titles != expected_inferences {
        return Err(format!(
            "docs/security/ROW-SECURITY.md `Accepted inferences` drifted from harness registry:\n  doc:      {inference_titles:#?}\n  registry: {expected_inferences:#?}"
        )
        .into());
    }

    Ok(())
}
