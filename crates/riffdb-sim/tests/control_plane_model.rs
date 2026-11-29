//! An explored-schedule model of ADR-0387 designation and fencing (CPC-004),
//! ADR-0405's `Fork` promotion and ADR-0403's `Continue` step, over Shuttle.
//!
//! The model is abstract: three nodes share one world behind one lock, the
//! lock standing for each node's report lock (annex 4.1), and every protocol
//! step is one critical section. Shuttle explores the interleavings of the
//! primary's writes, replication and releases, its death, elections that
//! move votes, a designee killed and restarted at each promotion phase, and
//! a vote granted during promotion. Each run checks, under every schedule of
//! a frozen seed budget:
//!
//! - one writer per epoch: every receipt of epoch e is written by one node;
//! - every designee holds every quorum-acknowledged (released) commit, at the
//!   designation and at the end;
//! - a promotion publishes exactly its designation's epoch, at most once;
//! - a `Fork` designee that never reached its epoch is designated again only
//!   by `Fork`;
//! - no frontier report is served between the promotion check and its
//!   commit;
//! - a node's reported epoch is the epoch of the latest boundary in its
//!   history (ADR-0403 decision 9), which a lagging voter changes only by
//!   applying the step;
//! - no suffix truncation of a node joining a promoted history removes a
//!   released commit;
//! - reports rank by (lineage epoch, sequence), so a voter holding a longer
//!   unreleased suffix of an older epoch is never designated over a released
//!   commit of a later one (a fixed state; ranking by sequence alone is its
//!   negative control).
//!
//! A follower behind an epoch step acknowledges a write of its older epoch
//! on the stepped chain (0b8debc36): the source admits an acknowledgement
//! whose lineage continues into its own from the same anchor, and counts it
//! by the exact receipt (sequence and hash).
//!
//! Real-time overlap of writers depends on the lease's clock bound, which
//! this model does not represent; the deterministic lease tests pin it.
//! Negative controls show each check bites, each caught by its own
//! assertion within the budget: a deposed primary stamping its frames with
//! its vote's epoch, a follower raising its epoch from a frame header
//! without the step, a frozen designee serving a report, a promotion at
//! its vote's epoch rather than its designation's, and a joining node that
//! truncates to its own latest boundary rather than to its common prefix
//! with the promoted history. Non-vacuity is counted
//! per run and jointly: a run counts only when the state a check guards was
//! reached in that run.
// req: CPC-004, CPC-027, CPC-028

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use shuttle::sync::Mutex;
use shuttle::thread;

/// Schedules explored per property, from a frozen seed.
const BUDGET: usize = 2_000;
const SEED: u64 = 0x0387_0405;

/// Runs in which a commit was released and then a `Fork` promotion
/// published, so the no-lost-commit check ran over a real failover.
static RELEASED_THEN_PROMOTED: AtomicUsize = AtomicUsize::new(0);
/// Runs in which a designee crashed at its phase and still promoted once.
static CRASHED_AND_PROMOTED: AtomicUsize = AtomicUsize::new(0);
/// Runs in which the primary stepped and a lagging voter acknowledged an
/// older-epoch receipt on the stepped chain.
static STEPPED_WITH_LOWER_EPOCH_ACK: AtomicUsize = AtomicUsize::new(0);
/// Runs in which a node joining a promoted history held a released commit
/// and kept it through its truncation.
static JOINED_HOLDING_RELEASED: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord)]
enum Kind {
    /// An application receipt.
    Write,
    /// An epoch step from the previous boundary to the entry's epoch
    /// (ADR-0403); written by a `Continue` designee.
    Step,
    /// A `Fork` promotion anchor at the entry's epoch with a new incarnation.
    Promotion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord)]
struct Entry {
    epoch: u64,
    seq: u64,
    writer: usize,
    kind: Kind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Designation {
    Fork,
    Continue,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Variant {
    Correct,
    /// A deposed primary stamps its frames with its vote's epoch.
    StampedFromVote,
    /// A follower raises its lineage epoch from a frame header.
    RaisedFromHeader,
    /// A designee serves frontier reports while frozen by its check.
    ReportsWhileFrozen,
    /// A designee promotes at the epoch its vote maps to, not its
    /// designation's.
    PromotesAtVote,
    /// A node joining a promoted history truncates to its own latest
    /// boundary rather than to its common prefix with the designee.
    TruncatesToBoundary,
    /// The leader ranks reports by sequence alone, ignoring their lineage
    /// epoch.
    RanksBySequence,
}

/// Where the designee of a `Fork` designation crashes and restarts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Crash {
    /// After designation, before its promotion check.
    BeforeCheck,
    /// After the check froze its reports, before the cutover.
    AfterCheck,
    /// After the cutover committed.
    AfterCutover,
}

#[derive(Clone, Debug)]
struct Node {
    alive: bool,
    /// The epoch the persisted vote maps to.
    vote: u64,
    /// The lineage epoch: the latest boundary in its history.
    lineage: u64,
    log: Vec<Entry>,
    /// Reports frozen by a promotion check (ADR-0405 decision 4).
    frozen: bool,
    /// Reports served while frozen.
    reported_frozen: usize,
}

impl Node {
    fn tail(&self) -> (u64, u64) {
        self.log
            .last()
            .map_or((0, 0), |entry| (self.lineage, entry.seq))
    }

    /// The anchor of its history: its latest promotion, if any.
    fn anchor(&self) -> Option<Entry> {
        self.log
            .iter()
            .rev()
            .find(|entry| entry.kind == Kind::Promotion)
            .copied()
    }
}

struct World {
    variant: Variant,
    nodes: Vec<Node>,
    /// Commits released under quorum acknowledgement.
    released: Vec<Entry>,
    /// Acknowledging followers of each exact receipt (sequence and hash).
    acks: BTreeMap<Entry, usize>,
    /// Acknowledgements of an older-epoch receipt on a stepped chain.
    lower_epoch_acks: usize,
    /// Whether a commit was released before the first promotion.
    released_before_promotion: bool,
    /// Writer of each epoch.
    writers: BTreeMap<u64, usize>,
    /// Designations in epoch order.
    designations: Vec<(u64, usize, Designation)>,
    /// Promotions published, by epoch.
    promotions: BTreeMap<u64, usize>,
}

impl World {
    fn new(variant: Variant) -> Self {
        let genesis = Entry {
            epoch: 2,
            seq: 1,
            writer: 0,
            kind: Kind::Step,
        };
        let node = Node {
            alive: true,
            vote: 2,
            lineage: 2,
            log: vec![genesis],
            frozen: false,
            reported_frozen: 0,
        };
        Self {
            variant,
            nodes: vec![node.clone(), node.clone(), node],
            released: Vec::new(),
            acks: BTreeMap::new(),
            lower_epoch_acks: 0,
            released_before_promotion: false,
            writers: BTreeMap::from([(2, 0)]),
            designations: vec![(2, 0, Designation::Continue)],
            promotions: BTreeMap::new(),
        }
    }

    fn record_writer(&mut self, epoch: u64, writer: usize) {
        let first = *self.writers.entry(epoch).or_insert(writer);
        assert_eq!(first, writer, "two writers of epoch {epoch}");
    }

    /// The lineage epoch a history implies: its latest boundary.
    fn boundary(log: &[Entry]) -> u64 {
        log.iter()
            .rev()
            .find(|entry| entry.kind != Kind::Write)
            .map_or(0, |entry| entry.epoch)
    }

    fn check_lineages(&self) {
        for (id, node) in self.nodes.iter().enumerate() {
            assert_eq!(
                node.lineage,
                Self::boundary(&node.log),
                "node {id} reports an epoch its history does not step to"
            );
        }
    }

    /// The primary `writer` admits and writes one receipt at `epoch`.
    fn write(&mut self, writer: usize, epoch: u64) -> Option<Entry> {
        let node = &mut self.nodes[writer];
        if !node.alive || node.vote != epoch || node.lineage != epoch {
            return None;
        }
        let entry = Entry {
            epoch,
            seq: node.tail().1 + 1,
            writer,
            kind: Kind::Write,
        };
        node.log.push(entry);
        self.record_writer(epoch, writer);
        Some(entry)
    }

    /// One frame of `from`'s `entry` to `to`. Its header carries the
    /// sender's lineage epoch (ADR-0403 decision 6).
    fn replicate(&mut self, from: usize, to: usize, entry: Entry) {
        let mut header = self.nodes[from].lineage;
        if self.variant == Variant::StampedFromVote {
            header = header.max(self.nodes[from].vote);
        }
        let node = &mut self.nodes[to];
        // Accepted at or above its lineage and not below its vote; a receipt
        // below its lineage, a step not from its lineage or a promotion
        // anchor inside a frame is refused.
        let refused = match entry.kind {
            Kind::Write => entry.epoch < node.lineage,
            Kind::Step => entry.epoch <= node.lineage || entry.epoch > header,
            Kind::Promotion => true,
        };
        if !node.alive
            || node.frozen
            || refused
            || header < node.lineage
            || header < node.vote
            || node.tail().1 + 1 != entry.seq
        {
            return;
        }
        node.log.push(entry);
        match entry.kind {
            Kind::Step | Kind::Promotion => node.lineage = entry.epoch,
            Kind::Write if self.variant == Variant::RaisedFromHeader => node.lineage = header,
            Kind::Write => {}
        }
        // Acknowledged only while the vote still maps to the frame's epoch,
        // under the report lock; the source admits an acknowledgement whose
        // lineage continues into its own from the same anchor, even below
        // its epoch (a follower behind a step).
        let lagging = node.lineage < header;
        let continues = node.lineage <= self.nodes[from].lineage
            && self.nodes[to].anchor() == self.nodes[from].anchor();
        let acknowledged = self.nodes[to].vote == header && entry.kind == Kind::Write && continues;
        if acknowledged {
            *self.acks.entry(entry).or_default() += 1;
            if lagging {
                self.lower_epoch_acks += 1;
            }
        }
        if header != entry.epoch {
            // A header above its receipt's epoch claims its sender writes
            // the header's epoch.
            self.record_writer(header, from);
        }
    }

    /// The primary releases `entry` under a quorum of one acknowledgement,
    /// only while its vote still maps to its epoch.
    fn release(&mut self, writer: usize, entry: Entry) {
        let node = &self.nodes[writer];
        if node.alive && node.vote == entry.epoch && self.acks.get(&entry).copied() >= Some(1) {
            self.released.push(entry);
            if self.promotions.is_empty() {
                self.released_before_promotion = true;
            }
        }
    }

    /// Candidate `candidate` wins votes for `epoch` from a majority of live
    /// nodes whose votes are lower; false without a majority.
    fn elect(&mut self, candidate: usize, epoch: u64) -> bool {
        if !self.nodes[candidate].alive || self.nodes[candidate].vote >= epoch {
            return false;
        }
        let voters = (0..3)
            .filter(|&id| self.nodes[id].alive && self.nodes[id].vote < epoch)
            .collect::<Vec<_>>();
        if voters.len() < 2 || !voters.contains(&candidate) {
            return false;
        }
        for id in voters {
            self.nodes[id].vote = epoch;
        }
        true
    }

    /// Node `id`'s frontier report: none while frozen by its promotion
    /// check (ADR-0405 decision 4), unless the variant breaks that.
    fn report(&mut self, id: usize) -> Option<(u64, u64)> {
        let variant = self.variant;
        let node = &mut self.nodes[id];
        if node.frozen {
            if variant != Variant::ReportsWhileFrozen {
                return None;
            }
            node.reported_frozen += 1;
        }
        Some(node.tail())
    }

    /// The leader of `epoch` collects reports from nodes voting at or above
    /// it, ranks them by (epoch, sequence), and designates the top, the
    /// latest designee on a tie. `None` without a majority.
    fn designate(&mut self, epoch: u64) -> Option<(usize, Designation)> {
        let mut reporters = Vec::new();
        for id in 0..3 {
            if self.nodes[id].alive && self.nodes[id].vote >= epoch && self.report(id).is_some() {
                reporters.push(id);
            }
        }
        if reporters.len() < 2 {
            return None;
        }
        let rank = |tail: (u64, u64)| {
            if self.variant == Variant::RanksBySequence {
                (tail.1, tail.0)
            } else {
                tail
            }
        };
        let best = reporters
            .iter()
            .map(|&id| self.nodes[id].tail())
            .max_by_key(|&tail| rank(tail))
            .expect("reports");
        let (latest_epoch, latest, latest_kind) = *self.designations.last().expect("seeded");
        let top = reporters
            .iter()
            .copied()
            .filter(|&id| self.nodes[id].tail() == best)
            .collect::<Vec<_>>();
        let chosen = if top.contains(&latest) {
            latest
        } else {
            top[0]
        };
        // ADR-0405 decision 7: continue only a latest designee at its epoch
        // or one designated by `Continue`.
        let kind = if chosen == latest
            && (latest_kind == Designation::Continue || best.0 >= latest_epoch)
        {
            Designation::Continue
        } else {
            Designation::Fork
        };
        if chosen == latest && latest_kind == Designation::Fork && best.0 < latest_epoch {
            assert_eq!(kind, Designation::Fork, "re-Fork, never Continue");
        }
        // Decision 6(d): the designee holds every released commit.
        for entry in &self.released {
            assert!(
                self.nodes[chosen].log.contains(entry),
                "designee {chosen} at {epoch} lacks released {entry:?}"
            );
        }
        self.designations.push((epoch, chosen, kind));
        Some((chosen, kind))
    }

    /// The designee's promotion check under the report lock: its vote maps
    /// to exactly `epoch`; reports freeze until the cutover.
    fn promotion_check(&mut self, designee: usize, epoch: u64) -> bool {
        let variant = self.variant;
        let node = &mut self.nodes[designee];
        let vote_ok = if variant == Variant::PromotesAtVote {
            node.vote >= epoch
        } else {
            node.vote == epoch
        };
        if !node.alive || !vote_ok || node.lineage >= epoch {
            return false;
        }
        node.frozen = true;
        true
    }

    /// The cutover: a promotion anchor at exactly the designated epoch.
    fn cut_over(&mut self, designee: usize, designated: u64) {
        assert!(
            self.nodes[designee].frozen,
            "a cutover only after its check"
        );
        assert_eq!(
            self.nodes[designee].reported_frozen, 0,
            "a frozen designee served a report between its check and its cutover"
        );
        let epoch = if self.variant == Variant::PromotesAtVote {
            self.nodes[designee].vote
        } else {
            designated
        };
        let (at, by, kind) = *self
            .designations
            .iter()
            .rev()
            .find(|(_, by, _)| *by == designee)
            .expect("a designation of the designee");
        assert_eq!(
            (epoch, by, kind),
            (at, designee, Designation::Fork),
            "a promotion publishes exactly its designation's epoch"
        );
        let node = &mut self.nodes[designee];
        let anchor = Entry {
            epoch,
            seq: node.tail().1 + 1,
            writer: designee,
            kind: Kind::Promotion,
        };
        node.log.push(anchor);
        node.lineage = epoch;
        node.frozen = false;
        *self.promotions.entry(epoch).or_default() += 1;
        assert_eq!(self.promotions[&epoch], 1, "one promotion per designation");
        self.record_writer(epoch, designee);
        self.truncate_to(designee);
    }

    /// Every other live node joins the promoted history by truncating its
    /// suffix past the common prefix with the designee (the unreported
    /// suffix an accepted-loss receipt covers); no truncation may remove a
    /// released commit.
    fn truncate_to(&mut self, designee: usize) {
        let history = self.nodes[designee].log.clone();
        for id in 0..3 {
            if id == designee || !self.nodes[id].alive {
                continue;
            }
            let variant = self.variant;
            let node = &mut self.nodes[id];
            let common = node
                .log
                .iter()
                .zip(&history)
                .take_while(|(held, kept)| held == kept)
                .count();
            let kept = if variant == Variant::TruncatesToBoundary {
                node.log
                    .iter()
                    .rposition(|entry| entry.kind != Kind::Write)
                    .map_or(0, |at| at + 1)
                    .min(common)
            } else {
                common
            };
            if variant == Variant::Correct
                && node.log[..kept]
                    .iter()
                    .any(|entry| self.released.contains(entry))
            {
                JOINED_HOLDING_RELEASED.fetch_add(1, Ordering::Relaxed);
            }
            for removed in node.log.drain(kept..) {
                assert!(
                    !self.released.contains(&removed),
                    "a truncation removed released {removed:?}"
                );
            }
            node.lineage = Self::boundary(&node.log);
        }
    }

    /// A `Continue` designee steps its own store with admission closed.
    fn step(&mut self, designee: usize, epoch: u64) {
        let node = &mut self.nodes[designee];
        if !node.alive || node.vote != epoch || node.lineage >= epoch {
            return;
        }
        let step = Entry {
            epoch,
            seq: node.tail().1 + 1,
            writer: designee,
            kind: Kind::Step,
        };
        node.log.push(step);
        node.lineage = epoch;
        self.record_writer(epoch, designee);
    }

    /// The designee crashes and restarts (ADR-0405 decision 6): a frozen
    /// attempt (`CutoverPending`) completes from its frozen record, a
    /// committed one is found and not repeated, and one before its check is
    /// closed, leaving the node at its anchor.
    fn crash_and_restart(&mut self, designee: usize, epoch: u64) {
        self.nodes[designee].alive = false;
        self.nodes[designee].alive = true;
        if self.promotions.contains_key(&epoch) {
            return;
        }
        if self.nodes[designee].frozen {
            self.cut_over(designee, epoch);
        }
    }

    fn finish(&self) {
        self.check_lineages();
        // Every released commit is held by the latest designee.
        let (_, latest, _) = *self.designations.last().expect("seeded");
        for entry in &self.released {
            assert!(self.nodes[latest].log.contains(entry), "lost {entry:?}");
        }
        for (epoch, count) in &self.promotions {
            assert_eq!(*count, 1, "one promotion at {epoch}");
        }
        if self.released_before_promotion && !self.promotions.is_empty() {
            RELEASED_THEN_PROMOTED.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Primary death, a designee killed and restarted at `crash`, and a vote
/// granted during promotion.
fn failover(variant: Variant, crash: Crash) {
    let world = Arc::new(Mutex::new(World::new(variant)));
    let primary = {
        let world = Arc::clone(&world);
        thread::spawn(move || {
            for _ in 0..2 {
                let Some(entry) = world.lock().unwrap().write(0, 2) else {
                    return;
                };
                for to in [1, 2] {
                    world.lock().unwrap().replicate(0, to, entry);
                }
                world.lock().unwrap().release(0, entry);
            }
        })
    };
    let killer = {
        let world = Arc::clone(&world);
        thread::spawn(move || world.lock().unwrap().nodes[0].alive = false)
    };
    // The term-2 leader, node 1, designates; its designee promotes in phases,
    // and may be killed between them and restarted.
    let election = {
        let world = Arc::clone(&world);
        thread::spawn(move || {
            if !world.lock().unwrap().elect(1, 3) {
                return;
            }
            let Some((designee, kind)) = world.lock().unwrap().designate(3) else {
                return;
            };
            if kind == Designation::Continue {
                world.lock().unwrap().step(designee, 3);
                return;
            }
            if crash == Crash::BeforeCheck {
                world.lock().unwrap().crash_and_restart(designee, 3);
                assert!(
                    !world.lock().unwrap().promotions.contains_key(&3),
                    "an attempt closed before its check never promotes"
                );
                return;
            }
            // Drain: nothing it reported remains to apply.
            if !world.lock().unwrap().promotion_check(designee, 3) {
                return;
            }
            if crash == Crash::AfterCheck {
                world.lock().unwrap().crash_and_restart(designee, 3);
            } else {
                world.lock().unwrap().cut_over(designee, 3);
                if crash == Crash::AfterCutover {
                    world.lock().unwrap().crash_and_restart(designee, 3);
                }
            }
            if world.lock().unwrap().promotions.get(&3) == Some(&1) {
                CRASHED_AND_PROMOTED.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    // A competing term whose vote may land during promotion.
    let competitor = {
        let world = Arc::clone(&world);
        thread::spawn(move || {
            if world.lock().unwrap().elect(2, 4) {
                let _ = world.lock().unwrap().designate(4);
            }
        })
    };
    for handle in [primary, killer, election, competitor] {
        handle.join().unwrap();
    }
    world.lock().unwrap().finish();
}

/// ADR-0403's case: a leadership blip continues the primary, which steps
/// its epoch while a lagging voter still receives earlier receipts.
fn continue_with_a_lagging_voter(variant: Variant) {
    let world = Arc::new(Mutex::new(World::new(variant)));
    let primary = {
        let world = Arc::clone(&world);
        thread::spawn(move || {
            let mut sent = Vec::new();
            if let Some(entry) = world.lock().unwrap().write(0, 2) {
                sent.push(entry);
            }
            // The blip: a term-2 election by the primary itself, then its
            // `Continue` designation and step.
            if !world.lock().unwrap().elect(0, 3) {
                return;
            }
            let designated = world.lock().unwrap().designate(3);
            if designated != Some((0, Designation::Continue)) {
                return;
            }
            world.lock().unwrap().step(0, 3);
            let step = *world.lock().unwrap().nodes[0].log.last().expect("stepped");
            sent.push(step);
            if let Some(entry) = world.lock().unwrap().write(0, 3) {
                sent.push(entry);
            }
            // The lagging voter, node 2, receives everything only now.
            for entry in sent {
                world.lock().unwrap().replicate(0, 2, entry);
                world.lock().unwrap().check_lineages();
            }
        })
    };
    let follower = {
        let world = Arc::clone(&world);
        thread::spawn(move || {
            let log = world.lock().unwrap().nodes[0].log.clone();
            for entry in log.into_iter().skip(1) {
                world.lock().unwrap().replicate(0, 1, entry);
            }
        })
    };
    primary.join().unwrap();
    follower.join().unwrap();
    let world = world.lock().unwrap();
    world.finish();
    if world.nodes[0].lineage == 3 && world.lower_epoch_acks > 0 {
        STEPPED_WITH_LOWER_EPOCH_ACK.fetch_add(1, Ordering::Relaxed);
    }
}

/// Lineage ranking over a fixed state (no interleaving to explore): node 1
/// promoted at epoch 3 by `Fork` and released `x1`; node 2, which never
/// joined the promoted history, holds a longer epoch-2 suffix the deposed
/// primary sent it but never released. The leader of epoch 4 ranks by
/// (lineage epoch, sequence) and designates node 1, continuing it; ranking
/// by sequence would designate node 2, which lacks `x1`.
fn designate_over_a_stale_lineage_suffix(variant: Variant) -> (usize, Designation) {
    let entry = |epoch, seq, writer, kind| Entry {
        epoch,
        seq,
        writer,
        kind,
    };
    let mut world = World::new(variant);
    let genesis = world.nodes[0].log[0];
    let w1 = entry(2, 2, 0, Kind::Write);
    let x1 = entry(3, 4, 1, Kind::Write);
    world.nodes[0].alive = false;
    world.nodes[1].log = vec![genesis, w1, entry(3, 3, 1, Kind::Promotion), x1];
    world.nodes[1].lineage = 3;
    world.nodes[2].log = vec![
        genesis,
        w1,
        entry(2, 3, 0, Kind::Write),
        entry(2, 4, 0, Kind::Write),
        entry(2, 5, 0, Kind::Write),
    ];
    for node in &mut world.nodes[1..] {
        node.vote = 4;
    }
    world.released = vec![w1, x1];
    world.writers.insert(3, 1);
    world.designations.push((3, 1, Designation::Fork));
    world.promotions.insert(3, 1);
    world.check_lineages();
    let designated = world.designate(4).expect("two reporters");
    world.finish();
    designated
}

fn explore(model: fn()) {
    shuttle::check_random_with_seed(model, SEED, BUDGET);
}

/// The message of the first violated check some schedule of the budget
/// reaches, if any.
fn caught(model: fn()) -> Option<String> {
    let payload = std::panic::catch_unwind(|| explore(model)).err()?;
    Some(
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| {
                payload
                    .downcast_ref::<&str>()
                    .map(|text| (*text).to_owned())
            })
            .unwrap_or_default(),
    )
}

/// The negative control `model` is caught by exactly the check `expected`
/// names, not by any other failure.
fn assert_caught_by(model: fn(), expected: &str) {
    let message = caught(model).expect("the broken variant is caught within the budget");
    assert!(
        message.contains(expected),
        "caught by another check: {message}"
    );
}

#[test]
fn one_writer_per_epoch_and_no_lost_commit_across_a_failover() {
    explore(|| failover(Variant::Correct, Crash::BeforeCheck));
    explore(|| failover(Variant::Correct, Crash::AfterCheck));
    explore(|| failover(Variant::Correct, Crash::AfterCutover));
    assert!(
        RELEASED_THEN_PROMOTED.load(Ordering::Relaxed) > 0,
        "no run released a commit and then promoted"
    );
    assert!(
        CRASHED_AND_PROMOTED.load(Ordering::Relaxed) > 0,
        "no run crashed its designee and still promoted once"
    );
    assert!(
        JOINED_HOLDING_RELEASED.load(Ordering::Relaxed) > 0,
        "no run truncated a joining node that held a released commit"
    );
}

#[test]
fn a_continued_primary_steps_while_a_voter_lags() {
    explore(|| continue_with_a_lagging_voter(Variant::Correct));
    assert!(
        STEPPED_WITH_LOWER_EPOCH_ACK.load(Ordering::Relaxed) > 0,
        "no run stepped while a lagging voter acknowledged an older receipt"
    );
}

#[test]
fn a_stale_lineage_suffix_is_never_designated_over_a_released_commit() {
    assert_eq!(
        designate_over_a_stale_lineage_suffix(Variant::Correct),
        (1, Designation::Continue)
    );
}

#[test]
fn a_ranking_by_sequence_alone_is_caught() {
    let payload = std::panic::catch_unwind(|| {
        designate_over_a_stale_lineage_suffix(Variant::RanksBySequence)
    })
    .expect_err("the broken ranking is caught");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(
        message.contains("designee 2 at 4 lacks released"),
        "caught by another check: {message}"
    );
}

#[test]
fn an_epoch_stamped_from_a_vote_is_caught() {
    assert_caught_by(
        || failover(Variant::StampedFromVote, Crash::AfterCheck),
        "two writers of epoch",
    );
}

#[test]
fn an_epoch_raised_from_a_frame_header_is_caught() {
    assert_caught_by(
        || continue_with_a_lagging_voter(Variant::RaisedFromHeader),
        "reports an epoch its history does not step to",
    );
}

#[test]
fn a_report_served_while_frozen_is_caught() {
    assert_caught_by(
        || failover(Variant::ReportsWhileFrozen, Crash::AfterCheck),
        "served a report between its check and its cutover",
    );
}

#[test]
fn a_promotion_at_its_votes_epoch_is_caught() {
    assert_caught_by(
        || failover(Variant::PromotesAtVote, Crash::AfterCheck),
        "exactly its designation's epoch",
    );
}

#[test]
fn a_truncation_past_the_common_prefix_is_caught() {
    assert_caught_by(
        || failover(Variant::TruncatesToBoundary, Crash::AfterCutover),
        "a truncation removed released",
    );
}
