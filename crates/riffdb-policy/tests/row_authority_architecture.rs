#![forbid(unsafe_code)]

//! Architecture proof for `OBL-0428-3`: the row-policy decision has one
//! definition (`decide_row_read_v1`) and zero duplicate copies (`ADR-0428`
//! decision 3).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root two levels above riffdb-policy")
        .to_path_buf()
}

fn collect_crate_src_rust_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let crates_dir = root.join("crates");
    let mut stack = Vec::new();
    for entry in fs::read_dir(&crates_dir).expect("read crates/") {
        let entry = entry.expect("crates entry");
        let src = entry.path().join("src");
        if src.is_dir() {
            stack.push(src);
        }
    }
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).expect("read src dir") {
            let entry = entry.expect("src entry");
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn relative_unix(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .expect("path inside workspace")
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

// req: RAP-006, RAP-007, RAP-008, RAP-011
#[test]
fn the_row_policy_decision_has_one_definition() {
    let root = workspace_root();
    let files = collect_crate_src_rust_files(&root);
    assert!(
        !files.is_empty(),
        "expected workspace crate source files under crates/*/src"
    );

    let mut decision_definitions = Vec::new();
    let mut evaluate_call_files = BTreeSet::new();

    for path in &files {
        let rel = relative_unix(&root, path);
        let source = fs::read_to_string(path).unwrap_or_else(|err| panic!("read {rel}: {err}"));

        for forbidden in [
            "allows_policy_record",
            "policy_allows_row",
            "filter_authorized_rows",
            "policy_visible_count",
        ] {
            assert!(
                !source.contains(forbidden),
                "duplicate or deleted row-policy decision helper `{forbidden}` must not appear in {rel}"
            );
        }

        for (index, line) in source.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") {
                continue;
            }
            if trimmed.contains("fn decide_row_read_v1") {
                decision_definitions.push(format!("{rel}:{}", index + 1));
            }
            if trimmed.contains("evaluate_row_policy(")
                && !trimmed.starts_with("pub fn evaluate_row_policy(")
                && !trimmed.starts_with("fn evaluate_row_policy(")
            {
                evaluate_call_files.insert(rel.clone());
            }
        }
    }

    assert_eq!(
        decision_definitions.len(),
        1,
        "expected exactly one `fn decide_row_read_v1` definition across crates/*/src, found {decision_definitions:?}"
    );
    assert!(
        decision_definitions[0].starts_with("crates/riffdb-policy/src/row_authority.rs:"),
        "the sole row-policy decision function must live in crates/riffdb-policy/src/row_authority.rs, found {:?}",
        decision_definitions[0]
    );

    let expected_evaluate_files = BTreeSet::from([
        "crates/riffdb-policy/src/row_authority.rs".to_owned(),
        "crates/riffdb-policy/src/row_policy.rs".to_owned(),
    ]);
    assert!(
        evaluate_call_files.is_subset(&expected_evaluate_files),
        "only crates/riffdb-policy may invoke `evaluate_row_policy(`; unexpected callers: {:?}",
        evaluate_call_files
            .difference(&expected_evaluate_files)
            .collect::<Vec<_>>()
    );
}
