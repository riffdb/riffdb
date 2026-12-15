#![forbid(unsafe_code)]
// req: SIM-007, SIM-010, CPC-004

//! ADR-0423 decision 3 architecture test (`OBL-0423-4`).
//!
//! Seam code in `riffdb-replication` and the seam modules of `riffdb-server`
//! must reach clocks, timers, task spawns, OS threads, and entropy only
//! through the decision 3 ports (`SeamClock`, `SeamRuntime`, `SeamEntropy`),
//! whose production implementations live strictly inside their dedicated port
//! modules. Every `tokio::select!` on the seam must be `biased;`.

use std::fs;
use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn rust_sources(root: PathBuf) -> Vec<PathBuf> {
    let mut pending = vec![root];
    let mut sources = Vec::new();
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(&path).expect("read source directory") {
            let entry_path = entry.expect("source entry").path();
            if entry_path.is_dir() {
                pending.push(entry_path);
            } else if entry_path.extension().is_some_and(|ext| ext == "rs") {
                sources.push(entry_path);
            }
        }
    }
    sources.sort();
    sources
}

/// Strips line comments, inline `#[cfg(test)]` modules/items, and
/// `#[cfg(feature = "test-fixtures")]` blocks so the scan inspects only
/// production seam code while preserving 1-based line numbers for diagnostics.
fn strip_test_and_comment_lines(source: &str) -> Vec<(usize, String)> {
    let mut out = Vec::new();
    let mut skip_depth: Option<i32> = None;
    let mut pending_skip = false;
    let mut in_block_comment = false;

    for (idx, raw_line) in source.lines().enumerate() {
        let line_no = idx + 1;
        let trimmed = raw_line.trim();

        // Handle block comments naively line-by-line (sufficient for Rust doc/comments).
        let mut cleaned = String::with_capacity(raw_line.len());
        let bytes = raw_line.as_bytes();
        let mut i = 0;
        let mut in_string = false;
        while i < bytes.len() {
            if in_block_comment {
                if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    in_block_comment = false;
                    i += 2;
                } else {
                    i += 1;
                }
                continue;
            }
            if !in_string && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
                break;
            }
            if !in_string && i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                in_block_comment = true;
                i += 2;
                continue;
            }
            if bytes[i] == b'"' && (i == 0 || bytes[i - 1] != b'\\') {
                in_string = !in_string;
            }
            cleaned.push(bytes[i] as char);
            i += 1;
        }

        let code = cleaned.trim();
        if let Some(ref mut depth) = skip_depth {
            for ch in code.chars() {
                match ch {
                    '{' => *depth += 1,
                    '}' => *depth -= 1,
                    _ => {}
                }
            }
            if *depth <= 0 {
                skip_depth = None;
            }
            continue;
        }

        if trimmed.starts_with("#[cfg(test)]")
            || trimmed.starts_with("#[cfg(feature = \"test-fixtures\")]")
        {
            pending_skip = true;
            continue;
        }

        if pending_skip {
            if code.is_empty() || code.starts_with("#[") {
                continue;
            }
            let opens = code.chars().filter(|&c| c == '{').count() as i32;
            let closes = code.chars().filter(|&c| c == '}').count() as i32;
            let has_semi = code.ends_with(';');
            pending_skip = false;
            if opens > closes {
                skip_depth = Some(opens - closes);
            } else if opens == 0 && !has_semi {
                // Multi-line signature before opening `{`
                skip_depth = Some(0);
            }
            continue;
        }

        if !code.is_empty() {
            out.push((line_no, code.to_owned()));
        }
    }
    out
}

/// Checks that every `tokio::select!` invocation in `lines` starts with `biased;`.
fn find_unbiased_selects(lines: &[(usize, String)]) -> Vec<usize> {
    let mut bad = Vec::new();
    for (idx, (line_no, line)) in lines.iter().enumerate() {
        if let Some(pos) = line.find("tokio::select!") {
            let after = &line[pos + "tokio::select!".len()..];
            let mut window = after.to_owned();
            for (_, next_line) in lines.iter().skip(idx + 1).take(3) {
                window.push(' ');
                window.push_str(next_line);
            }
            let body = window
                .split_once('{')
                .map(|(_, rest)| rest.trim_start())
                .unwrap_or("");
            if !body.starts_with("biased;") {
                bad.push(*line_no);
            }
        }
    }
    bad
}

const FORBIDDEN_PATTERNS: &[(&str, &str)] = &[
    ("Instant::now", "use SeamClock via seam_ports::now()"),
    ("SystemTime", "use SeamClock instead of SystemTime"),
    ("tokio::time::", "use SeamRuntime timers via seam_ports"),
    (
        "tokio::spawn",
        "use SeamRuntime::spawn via seam_ports::spawn",
    ),
    (
        "tokio::task::spawn",
        "use SeamRuntime via seam_ports::spawn / spawn_blocking",
    ),
    (
        "std::thread::spawn",
        "use SeamRuntime store-worker port via seam_ports",
    ),
    (
        "std::thread::Builder",
        "use SeamRuntime store-worker port via seam_ports",
    ),
    (
        "getrandom::",
        "use SeamEntropy via seam_ports::fill_entropy",
    ),
];

/// Seam modules in `crates/riffdb-server/src` covered by ADR-0423 decision 2 & 3.
const SERVER_SEAM_FILES: &[&str] = &[
    "crates/riffdb-server/src/control_plane_host.rs",
    "crates/riffdb-server/src/control_plane_host/registrations.rs",
    "crates/riffdb-server/src/control_plane_graph.rs",
    "crates/riffdb-server/src/cluster_administration.rs",
    "crates/riffdb-server/src/member_streams.rs",
    "crates/riffdb-server/src/member_registration_log.rs",
    "crates/riffdb-server/src/cutover_report_lock.rs",
    "crates/riffdb-server/src/cutover_hold_gate.rs",
    "crates/riffdb-server/src/daemon_demotion.rs",
    "crates/riffdb-server/src/daemon_promotion.rs",
    "crates/riffdb-server/src/daemon_promotion_designated.rs",
    "crates/riffdb-server/src/daemon_promotion_retry.rs",
    "crates/riffdb-server/src/daemon_follower.rs",
    "crates/riffdb-server/src/daemon_replication_roles.rs",
    "crates/riffdb-server/src/daemon_replication_roles_designation.rs",
    "crates/riffdb-server/src/replication_follower_receiver.rs",
    "crates/riffdb-server/src/replication_follower_worker.rs",
    "crates/riffdb-server/src/replication_follower_refusal.rs",
    "crates/riffdb-server/src/replication_bootstrap.rs",
    "crates/riffdb-server/src/replication_bootstrap_receiver.rs",
    "crates/riffdb-server/src/replication_bootstrap_source.rs",
    "crates/riffdb-server/src/replication_receiver_connection.rs",
    "crates/riffdb-server/src/replication_source.rs",
    "crates/riffdb-server/src/replication_source_bootstrap.rs",
    "crates/riffdb-server/src/replication_acknowledgement_turns.rs",
    "crates/riffdb-server/src/replication_publication.rs",
    "crates/riffdb-server/src/replication_registration_worker.rs",
    "crates/riffdb-server/src/lifecycle_service.rs",
];

/// Port implementation modules explicitly permitted to touch ambient OS/tokio
/// primitives (ADR-0423 decision 3).
const ALLOWED_PORT_MODULES: &[&str] = &[
    "crates/riffdb-replication/src/raft/seam_rt.rs",
    "crates/riffdb-replication/src/raft/tests.rs",
];

/// ADR-0423 OBL-0423-4: seam crates and server seam files reach clocks, timers,
/// task/thread spawns, and entropy only through the decision 3 ports, and every
/// `tokio::select!` on the seam is `biased;`.
// req: CPC-004, SIM-007
#[test]
fn seam_ports_have_no_ambient_effects() {
    let root = workspace_root();
    let mut files = rust_sources(root.join("crates/riffdb-replication/src"));
    for rel in SERVER_SEAM_FILES {
        let path = root.join(rel);
        assert!(
            path.exists(),
            "expected seam file missing: {}",
            path.display()
        );
        files.push(path);
    }

    let mut violations = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(&root)
            .expect("relative path")
            .to_string_lossy()
            .replace('\\', "/");
        if ALLOWED_PORT_MODULES.contains(&rel.as_str()) {
            continue;
        }
        let source = fs::read_to_string(&path).expect("seam source is UTF-8");
        let lines = strip_test_and_comment_lines(&source);

        for (line_no, line) in &lines {
            for (pattern, guidance) in FORBIDDEN_PATTERNS {
                if line.contains(pattern) {
                    violations.push(format!(
                        "{rel}:{line_no}: forbidden ambient `{pattern}` ({guidance}): {line}"
                    ));
                }
            }
            // Also catch `TokioInstant::now` and bare `use tokio::time::...` imports.
            if line.contains("TokioInstant::now") {
                violations.push(format!(
                    "{rel}:{line_no}: forbidden `TokioInstant::now` (use SeamClock): {line}"
                ));
            }
        }

        for line_no in find_unbiased_selects(&lines) {
            violations.push(format!(
                "{rel}:{line_no}: `tokio::select!` on the seam must start with `biased;`"
            ));
        }
    }

    assert!(
        violations.is_empty(),
        "ADR-0423 decision 3 ambient-effect violations ({} found):\n{}",
        violations.len(),
        violations.join("\n")
    );
}
