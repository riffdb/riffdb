//! The digest a designation records of every frontier report it used
//! (ADR-0387 decision 6e, CPC-006): exactly the reports the ranking read,
//! those read under a vote of the collecting term or later, so a receipt
//! holding them reproduces it.
//!
//! Version 1 hashes, with SHA-256, the domain tag followed by each report in
//! ascending node id order: node id, vote term, epoch, sequence and
//! incarnation as big-endian `u64`, the history hash, then `0` for no
//! prepared-cutover rank or `1`, the attempt as big-endian `u64` and the
//! cutover hash. ADR-0387 Amendment 2 item 2 adds the hand-off to that tag
//! byte: a report stating it hashes `2` in place of `0` and `3` in place of
//! `1`, so a report without it hashes as before. Reports are bounded by the
//! membership maximum.

use std::collections::BTreeMap;

use sha2::{Digest as _, Sha256};

use super::ControlNodeIdV1;

const DOMAIN: &[u8] = b"riffdb.control.reports-digest.v1\0";

/// One frontier report as the digest reads it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ControlReportDigestInputV1 {
    /// Term of the reporter's persisted vote when the report was read.
    pub vote_term: u64,
    /// Epoch of the last durable received frame.
    pub leadership_epoch: u64,
    /// Sequence of the last durable received frame.
    pub transaction_sequence: u64,
    /// Incarnation of the last durable received frame.
    pub history_incarnation: u64,
    /// History hash of the last durable received frame.
    pub history_hash: [u8; 32],
    /// The prepared-cutover rank: attempt and cutover hash.
    pub prepared_cutover: Option<(u64, [u8; 32])>,
    /// The reporter's durable hand-off at the reported head (ADR-0387
    /// Amendment 2 item 2).
    pub handed_off: bool,
}

/// The version 1 digest of `reports`, keyed and so ordered by node id.
#[must_use]
pub fn control_reports_digest_v1(
    reports: &BTreeMap<ControlNodeIdV1, ControlReportDigestInputV1>,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(DOMAIN);
    for (node, report) in reports {
        hasher.update(node.get().to_be_bytes());
        hasher.update(report.vote_term.to_be_bytes());
        hasher.update(report.leadership_epoch.to_be_bytes());
        hasher.update(report.transaction_sequence.to_be_bytes());
        hasher.update(report.history_incarnation.to_be_bytes());
        hasher.update(report.history_hash);
        let handed_off = if report.handed_off { 2 } else { 0 };
        match report.prepared_cutover {
            None => hasher.update([handed_off]),
            Some((attempt, hash)) => {
                hasher.update([handed_off | 1]);
                hasher.update(attempt.to_be_bytes());
                hasher.update(hash);
            }
        }
    }
    hasher.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(seed: u8) -> ControlReportDigestInputV1 {
        ControlReportDigestInputV1 {
            vote_term: 3,
            leadership_epoch: 4,
            transaction_sequence: 5,
            history_incarnation: 1,
            history_hash: [seed; 32],
            prepared_cutover: None,
            handed_off: false,
        }
    }

    #[test]
    fn the_digest_is_frozen_and_covers_every_field() {
        let id = |value| ControlNodeIdV1::new(value).unwrap();
        let reports = BTreeMap::from([(id(1), input(0xa1)), (id(2), input(0xa2))]);
        let digest = control_reports_digest_v1(&reports);
        let hex = digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(hex, FROZEN);
        let mut ranked = reports.clone();
        ranked.get_mut(&id(2)).unwrap().prepared_cutover = Some((1, [0xc0; 32]));
        let prepared = control_reports_digest_v1(&ranked)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(prepared, FROZEN_PREPARED);
        let mut voted = reports.clone();
        voted.get_mut(&id(1)).unwrap().vote_term = 4;
        assert_ne!(control_reports_digest_v1(&voted), digest);
        // ADR-0387 Amendment 2 item 2: the hand-off changes the digest, with
        // and without a prepared rank, and each distinctly.
        let mut handed = reports;
        handed.get_mut(&id(1)).unwrap().handed_off = true;
        let handed_digest = control_reports_digest_v1(&handed);
        assert_ne!(handed_digest, digest);
        let mut both = ranked.clone();
        both.get_mut(&id(2)).unwrap().handed_off = true;
        let both_digest = control_reports_digest_v1(&both);
        assert_ne!(both_digest, control_reports_digest_v1(&ranked));
        assert_ne!(both_digest, handed_digest);
    }

    const FROZEN: &str = "77fb49a85acc3b447372e1cfb29aa398c69b773e0785e54971ce59534dcdb8fd";

    /// The same two reports, node 2's carrying the prepared-cutover rank
    /// (attempt 1, cutover hash 0xc0 repeated): the `Some` branch.
    const FROZEN_PREPARED: &str =
        "6f10bab85bfa4f391db6725babf147430a9b610e0fa85488377b448f9a7819a9";
}
