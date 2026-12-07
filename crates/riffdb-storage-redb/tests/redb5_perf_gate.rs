#![forbid(unsafe_code)]
// req: STO-001

//! Verifies the recorded ADR-0419 Decision 7 C3D `perf-surface` A/B evidence
//! for WP-1014 (`docs/performance/wp-1014-redb-5.md`).

use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
struct PerfRow {
    profile: String,
    clients: u32,
    pair: u32,
    revision: String,
    docs_per_s: u64,
    p50_hundredths_ms: u64,
    p99_hundredths_ms: u64,
    writer_busy_tenths_us: u64,
    commit_tenths_us: u64,
    final_apply_tenths_us: u64,
    frame_tenths_bytes: u64,
}

fn parse_scaled_u64(raw: &str, fractional_digits: usize) -> u64 {
    let trimmed = raw.trim();
    let (whole_str, frac_str) = trimmed.split_once('.').unwrap_or((trimmed, ""));
    let whole: u64 = whole_str
        .parse()
        .unwrap_or_else(|err| panic!("invalid whole number in {trimmed:?}: {err}"));
    assert!(
        frac_str.len() <= fractional_digits,
        "unexpected fractional precision in {trimmed:?} (max {fractional_digits})"
    );
    let mut scale = 1_u64;
    for _ in 0..fractional_digits {
        scale *= 10;
    }
    let mut frac = if frac_str.is_empty() {
        0_u64
    } else {
        frac_str
            .parse()
            .unwrap_or_else(|err| panic!("invalid fraction in {trimmed:?}: {err}"))
    };
    for _ in 0..(fractional_digits - frac_str.len()) {
        frac *= 10;
    }
    whole * scale + frac
}

fn median_five(mut values: [u64; 5]) -> u64 {
    values.sort_unstable();
    values[2]
}

fn spread_five(values: [u64; 5]) -> u64 {
    let min = values.into_iter().min().unwrap_or(0);
    let max = values.into_iter().max().unwrap_or(0);
    max - min
}

#[test]
fn c3d_redb5_perf_surface_gate_holds() {
    let evidence_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/performance/wp-1014-redb-5.md");
    let content = std::fs::read_to_string(&evidence_path)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", evidence_path.display()));

    assert!(
        content.contains("C3D: c3d-standard-8, 8 vCPU, AMD EPYC 9B14"),
        "evidence must name the C3D benchmark specification"
    );

    // Public-repository redaction guard (AGENTS.md).
    for forbidden in ["/home/", "googleapis.com", "compute.internal", "gcloud "] {
        assert!(
            !content.contains(forbidden),
            "evidence contains unredacted token {forbidden:?}"
        );
    }

    let sha256_tokens: usize = content
        .split(|ch: char| !ch.is_ascii_hexdigit())
        .filter(|tok| {
            tok.len() == 64
                && tok
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
        .count();
    assert!(
        sha256_tokens >= 3,
        "evidence must record SHA-256 digests for main riffdbd, wp1014 riffdbd, and perf-surface (found {sha256_tokens})"
    );

    let mut in_runs = false;
    let mut rows = Vec::new();
    for line in content.lines() {
        if line.trim() == "## Every perf run" {
            in_runs = true;
            continue;
        }
        if !in_runs || !line.trim_start().starts_with('|') {
            continue;
        }
        let cells: Vec<&str> = line
            .trim()
            .trim_matches('|')
            .split('|')
            .map(str::trim)
            .collect();
        if cells.len() != 11 || cells[0] == "profile" || cells[0].starts_with('-') {
            continue;
        }
        rows.push(PerfRow {
            profile: cells[0].to_owned(),
            clients: cells[1]
                .parse()
                .unwrap_or_else(|err| panic!("invalid clients {:?}: {err}", cells[1])),
            pair: cells[2]
                .parse()
                .unwrap_or_else(|err| panic!("invalid pair {:?}: {err}", cells[2])),
            revision: cells[3].to_owned(),
            docs_per_s: parse_scaled_u64(cells[4], 0),
            p50_hundredths_ms: parse_scaled_u64(cells[5], 2),
            p99_hundredths_ms: parse_scaled_u64(cells[6], 2),
            writer_busy_tenths_us: parse_scaled_u64(cells[7], 1),
            commit_tenths_us: parse_scaled_u64(cells[8], 1),
            final_apply_tenths_us: parse_scaled_u64(cells[9], 1),
            frame_tenths_bytes: parse_scaled_u64(cells[10], 1),
        });
    }

    assert_eq!(
        rows.len(),
        40,
        "expected 40 interleaved measurements across 4 specs x 5 pairs x 2 revisions"
    );

    for (spec_idx, (profile, clients)) in [
        ("Standard", 32_u32),
        ("Standard", 1_u32),
        ("Hardened", 32_u32),
        ("Hardened", 1_u32),
    ]
    .into_iter()
    .enumerate()
    {
        let slice = &rows[spec_idx * 10..(spec_idx + 1) * 10];
        for pair in 1..=5_u32 {
            let pair_rows = &slice[((pair - 1) * 2) as usize..((pair - 1) * 2 + 2) as usize];
            let expected_order = if pair % 2 == 1 {
                ["main", "wp1014"]
            } else {
                ["wp1014", "main"]
            };
            assert_eq!(pair_rows[0].profile, profile);
            assert_eq!(pair_rows[0].clients, clients);
            assert_eq!(pair_rows[0].pair, pair);
            assert_eq!(pair_rows[0].revision, expected_order[0]);
            assert_eq!(pair_rows[1].profile, profile);
            assert_eq!(pair_rows[1].clients, clients);
            assert_eq!(pair_rows[1].pair, pair);
            assert_eq!(pair_rows[1].revision, expected_order[1]);
        }
    }

    // ADR-0419 Decision 7 gate: Standard base-row writes at 32 clients.
    let std_c32: Vec<&PerfRow> = rows
        .iter()
        .filter(|row| row.profile == "Standard" && row.clients == 32)
        .collect();
    let main_rates: [u64; 5] = std_c32
        .iter()
        .filter(|row| row.revision == "main")
        .map(|row| row.docs_per_s)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let wp_rates: [u64; 5] = std_c32
        .iter()
        .filter(|row| row.revision == "wp1014")
        .map(|row| row.docs_per_s)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let main_rate_median = median_five(main_rates);
    let wp_rate_median = median_five(wp_rates);
    let main_rate_spread = spread_five(main_rates);
    assert!(
        wp_rate_median + main_rate_spread >= main_rate_median && wp_rate_median >= main_rate_median,
        "Standard c32 throughput gate failed: wp1014 median {wp_rate_median} vs main median {main_rate_median} (spread {main_rate_spread})"
    );

    let main_p99: [u64; 5] = std_c32
        .iter()
        .filter(|row| row.revision == "main")
        .map(|row| row.p99_hundredths_ms)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let wp_p99: [u64; 5] = std_c32
        .iter()
        .filter(|row| row.revision == "wp1014")
        .map(|row| row.p99_hundredths_ms)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert!(
        median_five(wp_p99) <= median_five(main_p99) + spread_five(main_p99),
        "Standard c32 write_p99_ms regressed past main spread"
    );

    let main_busy: [u64; 5] = std_c32
        .iter()
        .filter(|row| row.revision == "main")
        .map(|row| row.writer_busy_tenths_us)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let wp_busy: [u64; 5] = std_c32
        .iter()
        .filter(|row| row.revision == "wp1014")
        .map(|row| row.writer_busy_tenths_us)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert!(
        median_five(wp_busy) <= median_five(main_busy) + spread_five(main_busy),
        "Standard c32 writer_busy_us_per_doc regressed past main spread"
    );

    // Direct synchronous redb 5.0 commits under Hardened at 32 clients also hold within spread.
    let hard_c32: Vec<&PerfRow> = rows
        .iter()
        .filter(|row| row.profile == "Hardened" && row.clients == 32)
        .collect();
    let hard_main_rates: [u64; 5] = hard_c32
        .iter()
        .filter(|row| row.revision == "main")
        .map(|row| row.docs_per_s)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let hard_wp_rates: [u64; 5] = hard_c32
        .iter()
        .filter(|row| row.revision == "wp1014")
        .map(|row| row.docs_per_s)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    assert!(
        median_five(hard_wp_rates) + spread_five(hard_main_rates) >= median_five(hard_main_rates),
        "Hardened c32 throughput regressed past main spread"
    );
}
