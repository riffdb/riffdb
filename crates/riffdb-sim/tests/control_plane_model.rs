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
//!   applying the step.
//!
//! Real-time overlap of writers depends on the lease's clock bound, which
//! this model does not represent; the deterministic lease tests pin it.
//! Two negative controls show the checks bite: a deposed primary stamping
//! its frames with its vote's epoch, and a follower raising its epoch from a
//! frame header without the step, are each caught within the budget.
// req: CPC-004, CPC-027, CPC-028

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use shuttle::sync::Mutex;
use shuttle::thread;

/// Schedules explored per property, from a frozen seed.
const BUDGET: usize = 2_000;
const SEED: u64 = 0x0387_0405;

/// Schedules in which a `Fork` promotion, a release and a step happened, so
/// the properties are not checked vacuously.
static PROMOTED: AtomicUsize = AtomicUsize::new(0);
static RELEASED: AtomicUsize = AtomicUsize::new(0);
static STEPPED: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    /// An application receipt.
    Write,
    /// An epoch step from the previous boundary to the entry's epoch
    /// (ADR-0403); written by a `Continue` designee.
    Step,
    /// A `Fork` promotion anchor at the entry's epoch with a new incarnation.
    Promotion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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
}

impl Node {
    fn tail(&self) -> (u64, u64) {
        self.log
            .last()
            .map_or((0, 0), |entry| (self.lineage, entry.seq))
    }
}

struct World {
    variant: Variant,
    nodes: Vec<Node>,
    /// Commits released under quorum acknowledgement.
    released: Vec<Entry>,
    /// Acknowledging followers of each primary receipt sequence.
    acks: BTreeMap<u64, usize>,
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
        };
        Self {
            variant,
            nodes: vec![node.clone(), node.clone(), node],
            released: Vec::new(),
            acks: BTreeMap::new(),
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
        // under the report lock.
        let acknowledged = node.vote == header && entry.kind == Kind::Write;
        if acknowledged {
            *self.acks.entry(entry.seq).or_default() += 1;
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
        if node.alive && node.vote == entry.epoch && self.acks.get(&entry.seq).copied() >= Some(1) {
            self.released.push(entry);
            RELEASED.fetch_add(1, Ordering::Relaxed);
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

    /// The leader of `epoch` collects reports from nodes voting at or above
    /// it and not frozen, ranks them by (epoch, sequence), and designates the
    /// top, the latest designee on a tie. `None` without a majority.
    fn designate(&mut self, epoch: u64) -> Option<(usize, Designation)> {
        let reporters = (0..3)
            .filter(|&id| {
                let node = &self.nodes[id];
                node.alive && node.vote >= epoch && !node.frozen
            })
            .collect::<Vec<_>>();
        if reporters.len() < 2 {
            return None;
        }
        let best = reporters
            .iter()
            .map(|&id| self.nodes[id].tail())
            .max()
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
        let node = &mut self.nodes[designee];
        if !node.alive || node.vote != epoch || node.lineage >= epoch {
            return false;
        }
        node.frozen = true;
        true
    }

    /// The cutover: a promotion anchor at exactly the designated epoch.
    fn cut_over(&mut self, designee: usize, epoch: u64) {
        let node = &mut self.nodes[designee];
        assert!(node.frozen, "a cutover only after its check");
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
        PROMOTED.fetch_add(1, Ordering::Relaxed);
        assert_eq!(self.promotions[&epoch], 1, "one promotion per designation");
        self.record_writer(epoch, designee);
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
        STEPPED.fetch_add(1, Ordering::Relaxed);
        self.record_writer(epoch, designee);
    }

    fn finish(&self) {
        self.check_lineages();
        // Every released commit is held by the latest designee.
        let (_, latest, _) = *self.designations.last().expect("seeded");
        for entry in &self.released {
            assert!(self.nodes[latest].log.contains(entry), "lost {entry:?}");
        }
    }
}

/// Primary death, a designee killed and restarted at each phase, and a
/// vote granted during promotion.
fn failover(variant: Variant) {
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
            // Drain: nothing it reported remains to apply.
            if !world.lock().unwrap().promotion_check(designee, 3) {
                return;
            }
            // A crash between the check and the cutover; restart completes
            // the frozen record.
            world.lock().unwrap().nodes[designee].alive = false;
            world.lock().unwrap().nodes[designee].alive = true;
            world.lock().unwrap().cut_over(designee, 3);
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
    world.lock().unwrap().finish();
}

fn explore(model: fn()) {
    shuttle::check_random_with_seed(model, SEED, BUDGET);
}

/// Whether some schedule of the budget violates a check.
fn caught(model: fn()) -> bool {
    std::panic::catch_unwind(|| explore(model)).is_err()
}

#[test]
fn one_writer_per_epoch_and_no_lost_commit_across_a_failover() {
    explore(|| failover(Variant::Correct));
    assert!(PROMOTED.load(Ordering::Relaxed) > 0, "no schedule promoted");
    assert!(RELEASED.load(Ordering::Relaxed) > 0, "no schedule released");
}

#[test]
fn a_continued_primary_steps_while_a_voter_lags() {
    explore(|| continue_with_a_lagging_voter(Variant::Correct));
    assert!(STEPPED.load(Ordering::Relaxed) > 0, "no schedule stepped");
}

#[test]
fn an_epoch_stamped_from_a_vote_is_caught() {
    assert!(caught(|| failover(Variant::StampedFromVote)));
}

#[test]
fn an_epoch_raised_from_a_frame_header_is_caught() {
    assert!(caught(|| continue_with_a_lagging_voter(
        Variant::RaisedFromHeader
    )));
}
