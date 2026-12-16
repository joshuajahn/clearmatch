//! The deterministic matching engine.
//!
//! # Determinism contract
//! Given the same `Config` and the same input sequence, the engine produces a
//! byte-identical output sequence. To guarantee that:
//! * only *event time* is used (never the wall clock);
//! * every collection whose iteration order can influence a decision is a
//!   `BTreeMap`/`BTreeSet`; hash maps (unseeded FxHash) are used only for
//!   point lookups and are never iterated;
//! * ties are always broken by explicit keys (time distance, then id).
//!
//! # Lifecycle
//! Matches are declared eagerly, the moment a consistent allocation exists.
//! Breaks are declared lazily, when the event-time watermark passes a record's
//! deadline, so late or corrected data gets a chance to resolve it first. A
//! correction that touches a matched or broken record undoes that decision
//! (`Unmatched` / `Reopened`) and re-runs matching.

use crate::event::{Action, Event, Key, Nanos, Source};
use crate::money::{Notional, Qty};
use crate::outcome::{BreakKind, MatchKind, Outcome, Output, UnmatchReason};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const SEEN_BUCKET: Nanos = 100_000_000;

/// Tunables. All durations are in event-time nanoseconds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    /// Max |t_internal - t_fill| for two records to be considered related.
    pub match_window: Nanos,
    /// How far behind the max seen event time the watermark trails.
    pub allowed_lateness: Nanos,
    /// Decided records are kept this long (event time) so corrections can undo them.
    /// Events older than `watermark - retention` are rejected as `LateEvent`.
    pub retention: Nanos,
    /// Allowed notional difference per share, in price micro-units. Absorbs
    /// average-price rounding on the internal side.
    pub price_tolerance: i64,
    /// Max free fills considered when searching for a split allocation.
    pub max_candidates: usize,
    /// Max number of fills in one split allocation.
    pub max_split: usize,
    /// Max DFS nodes per subset search (bounds worst-case latency).
    pub search_budget: u32,
    /// When a fill arrives, max open bookings (nearest in time) it is offered to.
    pub max_internal_tries: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            match_window: 2_000_000_000,
            allowed_lateness: 1_000_000_000,
            retention: 10_000_000_000,
            price_tolerance: 1,
            max_candidates: 16,
            max_split: 6,
            search_budget: 2_000,
            max_internal_tries: 8,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Status {
    Open,
    Matched(u64),
    Broken(u64),
    Cancelled,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Venue {
    /// Waiting for an exchange print.
    Pending,
    /// Linked to a print; verified at the venue deadline.
    Linked(u64),
    Verified,
    Broken(u64),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Rec {
    ev: Event,
    status: Status,
    deadline: Nanos,
    /// Internal only: last search found more than one valid allocation.
    ambiguous: bool,
    /// Broker fills only.
    venue: Venue,
    venue_deadline: Nanos,
    /// Exchange prints only: the fill this print is linked to.
    linked_fill: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Book {
    /// Open internal records, by (event_time, id).
    internals: BTreeSet<(Nanos, u64)>,
    /// Open broker fills that carry no order reference.
    free_fills: BTreeSet<(Nanos, u64)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct MatchRec {
    internal: u64,
    fills: Vec<u64>,
    gc_at: Nanos,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct BreakRec {
    internal: Option<u64>,
    fills: Vec<u64>,
    /// Fills whose *venue* check this break closed.
    venue_fills: Vec<u64>,
    print: Option<u64>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
enum Timer {
    InternalDeadline(u64),
    FillDeadline(u64),
    VenueDeadline(u64),
    PrintDeadline(u64),
    GcMatch(u64),
    GcBreak(u64),
    GcRecord(Source, u64),
}

/// Counters exposed for monitoring and benchmarks. Not part of the output stream.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stats {
    pub events: u64,
    pub duplicates: u64,
    pub stale_versions: u64,
    pub matches: u64,
    pub unmatches: u64,
    pub breaks: u64,
    pub reopened: u64,
    pub venue_verified: u64,
    pub subset_searches: u64,
    pub search_exhausted: u64,
    pub gc_records: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Engine {
    cfg: Config,
    /// (source, event_id) -> payload fingerprint. Lookup only.
    seen: FxHashMap<(Source, u64), u64>,
    /// Dedupe keys bucketed by event-time second, so expiry is incremental.
    seen_buckets: BTreeMap<Nanos, Vec<(Source, u64)>>,
    internals: FxHashMap<u64, Rec>,
    fills: FxHashMap<u64, Rec>,
    prints: FxHashMap<u64, Rec>,
    books: FxHashMap<Key, Book>,
    /// internal id -> open fills that reference it (ordered, so iteration is deterministic).
    claims: FxHashMap<u64, BTreeSet<u64>>,
    /// exchange exec id -> broker fill id.
    venue_index: FxHashMap<u64, u64>,
    matches: FxHashMap<u64, MatchRec>,
    breaks: FxHashMap<u64, BreakRec>,
    timers: BTreeSet<(Nanos, Timer)>,
    max_time: Nanos,
    watermark: Nanos,
    next_match_id: u64,
    next_break_id: u64,
    input_seq: u64,
    out_seq: u64,
    stats: Stats,
    #[serde(skip)]
    cur: Vec<Output>,
}

/// Result of a constrained subset search.
enum Search {
    None,
    Unique(Vec<u64>),
    /// Two or more allocations of the same (minimal) size; first one found is kept for diagnostics.
    Ambiguous(Vec<u64>),
    /// Search budget ran out before the space was covered.
    Exhausted,
}

impl Engine {
    pub fn new(cfg: Config) -> Self {
        Engine {
            cfg,
            seen: FxHashMap::default(),
            seen_buckets: BTreeMap::new(),
            internals: FxHashMap::default(),
            fills: FxHashMap::default(),
            prints: FxHashMap::default(),
            books: FxHashMap::default(),
            claims: FxHashMap::default(),
            venue_index: FxHashMap::default(),
            matches: FxHashMap::default(),
            breaks: FxHashMap::default(),
            timers: BTreeSet::new(),
            max_time: Nanos::MIN,
            watermark: Nanos::MIN,
            next_match_id: 1,
            next_break_id: 1,
            input_seq: 0,
            out_seq: 0,
            stats: Stats::default(),
            cur: Vec::new(),
        }
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }
    pub fn stats(&self) -> &Stats {
        &self.stats
    }
    /// Number of input events consumed so far (including duplicates).
    pub fn input_seq(&self) -> u64 {
        self.input_seq
    }
    /// Sequence number of the last output emitted.
    pub fn out_seq(&self) -> u64 {
        self.out_seq
    }
    pub fn watermark(&self) -> Nanos {
        self.watermark
    }
    /// Records currently held in memory (all states).
    pub fn live_records(&self) -> usize {
        self.internals.len() + self.fills.len() + self.prints.len()
    }

    /// Consume one event, appending any outputs it causes to `out`.
    pub fn process(&mut self, ev: &Event, out: &mut Vec<Output>) {
        self.input_seq += 1;
        self.stats.events += 1;
        debug_assert!(self.cur.is_empty());
        self.process_inner(ev);
        self.advance();
        out.append(&mut self.cur);
    }

    /// End of stream: push the watermark to +inf and declare every remaining break.
    pub fn flush(&mut self, out: &mut Vec<Output>) {
        self.watermark = Nanos::MAX;
        self.fire_timers(false);
        out.append(&mut self.cur);
    }

    // ---------------------------------------------------------------- input

    fn process_inner(&mut self, ev: &Event) {
        // Exact redeliveries are dropped first, so at-least-once upstream delivery
        // never produces spurious LateEvent breaks while the key is remembered.
        let fp = ev.fingerprint();
        if self.seen.get(&(ev.source, ev.event_id)) == Some(&fp) {
            self.stats.duplicates += 1;
            return;
        }
        // Reject events too old to reconcile safely (their records may be forgotten).
        let horizon = self.watermark.saturating_sub(self.cfg.retention);
        if self.watermark != Nanos::MIN && ev.event_time < horizon {
            self.emit_simple_break(BreakKind::LateEvent, ev);
            return;
        }
        match self.seen.get(&(ev.source, ev.event_id)) {
            Some(&f) if f == fp => {
                self.stats.duplicates += 1;
                return;
            }
            Some(_) => {
                self.emit_simple_break(BreakKind::IdConflict, ev);
                return;
            }
            None => {
                self.seen.insert((ev.source, ev.event_id), fp);
                let bucket = ev.event_time.div_euclid(SEEN_BUCKET);
                self.seen_buckets
                    .entry(bucket)
                    .or_default()
                    .push((ev.source, ev.event_id));
            }
        }
        if ev.event_time > self.max_time {
            self.max_time = ev.event_time;
        }
        match ev.source {
            Source::Internal => self.on_internal(ev),
            Source::Broker => self.on_fill(ev),
            Source::Exchange => self.on_print(ev),
        }
    }

    fn emit_simple_break(&mut self, kind: BreakKind, ev: &Event) {
        let break_id = self.next_break_id;
        self.next_break_id += 1;
        self.stats.breaks += 1;
        self.emit(Outcome::Break {
            break_id,
            kind,
            key: Some(ev.key()),
            internal: None,
            fills: vec![],
            print: None,
            expected_qty: 0,
            actual_qty: ev.qty.raw(),
            notional_diff: 0,
            source: Some(ev.source),
            event_id: Some(ev.event_id),
        });
    }

    fn new_rec(&self, ev: &Event) -> Rec {
        Rec {
            ev: ev.clone(),
            status: Status::Cancelled,
            deadline: 0,
            ambiguous: false,
            venue: Venue::Pending,
            venue_deadline: 0,
            linked_fill: 0,
        }
    }

    fn deadline_for(&self, t: Nanos) -> Nanos {
        t.max(self.watermark).saturating_add(self.cfg.match_window)
    }

    fn on_internal(&mut self, ev: &Event) {
        let id = ev.id;
        let mut released = Vec::new();
        match self.internals.get(&id) {
            None => {
                let rec = self.new_rec(ev);
                self.internals.insert(id, rec);
            }
            Some(r) if ev.version <= r.ev.version => {
                self.stats.stale_versions += 1;
                return;
            }
            Some(r) => {
                let reason = if ev.action == Action::Cancel {
                    UnmatchReason::InternalCancelled
                } else {
                    UnmatchReason::InternalAmended
                };
                match r.status {
                    Status::Open => self.unindex_internal(id),
                    Status::Matched(m) => {
                        released = self.unmatch(m, reason);
                        self.unindex_internal(id);
                    }
                    Status::Broken(b) => {
                        released = self.reopen(b);
                        self.unindex_internal(id);
                    }
                    Status::Cancelled => {}
                }
                self.internals.get_mut(&id).unwrap().ev = ev.clone();
            }
        }
        if ev.action == Action::Cancel {
            let rec = self.internals.get_mut(&id).unwrap();
            rec.status = Status::Cancelled;
            let gc = rec.ev.event_time.saturating_add(self.cfg.retention);
            self.timers
                .insert((gc, Timer::GcRecord(Source::Internal, id)));
        } else {
            self.open_internal(id);
            self.try_match_internal(id, None);
        }
        for f in released {
            self.retry_fill(f);
        }
    }

    fn on_fill(&mut self, ev: &Event) {
        let id = ev.id;
        let mut released_internal = None;
        let mut released_fills = Vec::new();
        match self.fills.get(&id) {
            None => {
                let rec = self.new_rec(ev);
                self.fills.insert(id, rec);
            }
            Some(r) if ev.version <= r.ev.version => {
                self.stats.stale_versions += 1;
                return;
            }
            Some(r) => {
                let reason = if ev.action == Action::Cancel {
                    UnmatchReason::FillCancelled
                } else {
                    UnmatchReason::FillAmended
                };
                let (status, venue, old_venue_ref) = (r.status, r.venue, r.ev.venue_ref);
                match status {
                    Status::Open => self.unindex_fill(id),
                    Status::Matched(m) => {
                        released_internal = Some(self.matches[&m].internal);
                        released_fills = self.unmatch(m, reason);
                        self.unindex_fill(id);
                    }
                    Status::Broken(b) => {
                        released_internal = self.breaks.get(&b).and_then(|x| x.internal);
                        released_fills = self.reopen(b);
                        self.unindex_fill(id);
                    }
                    Status::Cancelled => {}
                }
                // Reset venue verification; it will be re-run against the new economics.
                if let Venue::Broken(b) = venue {
                    self.reopen(b);
                }
                if old_venue_ref != 0 {
                    self.unlink_print(old_venue_ref, id);
                    self.venue_index.remove(&old_venue_ref);
                }
                let rec = self.fills.get_mut(&id).unwrap();
                rec.ev = ev.clone();
                rec.venue = Venue::Pending;
                rec.venue_deadline = 0;
            }
        }
        if ev.action == Action::Cancel {
            let rec = self.fills.get_mut(&id).unwrap();
            rec.status = Status::Cancelled;
            let gc = rec.ev.event_time.saturating_add(self.cfg.retention);
            self.timers
                .insert((gc, Timer::GcRecord(Source::Broker, id)));
            // A cancelled fill releases its print, which must again find a confirmation.
            if ev.venue_ref != 0 {
                self.unlink_print(ev.venue_ref, id);
                self.venue_index.remove(&ev.venue_ref);
            }
            if ev.order_ref == 0 {
                self.retry_ambiguous_near(ev.key(), ev.event_time);
            }
        } else {
            // A late confirmation can resolve a break already declared on the internal it references.
            if ev.order_ref != 0 {
                if let Some(Status::Broken(b)) = self.internals.get(&ev.order_ref).map(|r| r.status)
                {
                    let more = self.reopen(b);
                    released_fills.extend(more);
                }
            }
            self.open_fill(id);
            self.link_venue_from_fill(id);
            self.retry_fill(id);
        }
        if let Some(i) = released_internal {
            self.try_match_internal(i, None);
        }
        for f in released_fills {
            if f != id {
                self.retry_fill(f);
            }
        }
    }

    fn on_print(&mut self, ev: &Event) {
        let id = ev.id;
        match self.prints.get(&id) {
            None => {
                let mut rec = self.new_rec(ev);
                rec.status = Status::Open;
                self.prints.insert(id, rec);
            }
            Some(r) if ev.version <= r.ev.version => {
                self.stats.stale_versions += 1;
                return;
            }
            Some(r) => {
                let (status, linked) = (r.status, r.linked_fill);
                if let Status::Broken(b) = status {
                    self.reopen(b);
                }
                if linked != 0 {
                    // Re-verify the linked fill against the corrected print.
                    let venue = self.fills.get(&linked).map(|f| f.venue);
                    if let Some(Venue::Broken(b)) = venue {
                        self.reopen(b);
                    }
                    if let Some(f) = self.fills.get_mut(&linked) {
                        f.venue = Venue::Linked(id);
                        self.schedule_venue(linked);
                    }
                }
                let rec = self.prints.get_mut(&id).unwrap();
                rec.ev = ev.clone();
                rec.status = Status::Open;
            }
        }
        if ev.action == Action::Cancel {
            let rec = self.prints.get_mut(&id).unwrap();
            rec.status = Status::Cancelled;
            let linked = rec.linked_fill;
            rec.linked_fill = 0;
            if linked != 0 {
                if let Some(f) = self.fills.get_mut(&linked) {
                    if f.venue == Venue::Linked(id) {
                        f.venue = Venue::Pending;
                    }
                }
            }
            let gc = ev.event_time.saturating_add(self.cfg.retention);
            self.timers
                .insert((gc, Timer::GcRecord(Source::Exchange, id)));
            return;
        }
        let dl = self.deadline_for(ev.event_time);
        let rec = self.prints.get_mut(&id).unwrap();
        rec.deadline = dl;
        self.timers.insert((dl, Timer::PrintDeadline(id)));
        if let Some(&f) = self.venue_index.get(&id) {
            self.link(f, id);
        }
    }

    // ------------------------------------------------------------- indexing

    fn open_internal(&mut self, id: u64) {
        let dl = {
            let t = self.internals[&id].ev.event_time;
            self.deadline_for(t)
        };
        let rec = self.internals.get_mut(&id).unwrap();
        rec.status = Status::Open;
        rec.deadline = dl;
        rec.ambiguous = false;
        let (key, t) = (rec.ev.key(), rec.ev.event_time);
        self.books.entry(key).or_default().internals.insert((t, id));
        self.timers.insert((dl, Timer::InternalDeadline(id)));
    }

    fn unindex_internal(&mut self, id: u64) {
        let rec = &self.internals[&id];
        let (key, t) = (rec.ev.key(), rec.ev.event_time);
        if let Some(b) = self.books.get_mut(&key) {
            b.internals.remove(&(t, id));
            if b.internals.is_empty() && b.free_fills.is_empty() {
                self.books.remove(&key);
            }
        }
    }

    fn open_fill(&mut self, id: u64) {
        let dl = {
            let t = self.fills[&id].ev.event_time;
            self.deadline_for(t)
        };
        let rec = self.fills.get_mut(&id).unwrap();
        rec.status = Status::Open;
        rec.deadline = dl;
        let (key, t, oref) = (rec.ev.key(), rec.ev.event_time, rec.ev.order_ref);
        if oref != 0 {
            self.claims.entry(oref).or_default().insert(id);
        } else {
            self.books
                .entry(key)
                .or_default()
                .free_fills
                .insert((t, id));
        }
        self.timers.insert((dl, Timer::FillDeadline(id)));
    }

    fn unindex_fill(&mut self, id: u64) {
        let rec = &self.fills[&id];
        let (key, t, oref) = (rec.ev.key(), rec.ev.event_time, rec.ev.order_ref);
        if oref != 0 {
            if let Some(c) = self.claims.get_mut(&oref) {
                c.remove(&id);
                if c.is_empty() {
                    self.claims.remove(&oref);
                }
            }
        } else if let Some(b) = self.books.get_mut(&key) {
            b.free_fills.remove(&(t, id));
            if b.internals.is_empty() && b.free_fills.is_empty() {
                self.books.remove(&key);
            }
        }
    }

    // ------------------------------------------------------------- matching

    /// Fills that reference `internal` and are still open, restricted to the internal's key.
    fn claimed_fills(&self, internal: u64, key: Key) -> Vec<u64> {
        match self.claims.get(&internal) {
            None => vec![],
            Some(set) => set
                .iter()
                .copied()
                .filter(|f| self.fills[f].ev.key() == key)
                .collect(),
        }
    }

    fn tol(&self, qty: Qty) -> i128 {
        qty.raw().unsigned_abs() as i128 * self.cfg.price_tolerance as i128
    }

    /// Up to `max_candidates` open free fills in the key and time window, nearest in time
    /// first (ties by id). Walks outward from `t`, so cost is independent of book depth.
    fn candidates(&self, key: Key, t: Nanos, max_qty: i64) -> Vec<u64> {
        let Some(book) = self.books.get(&key) else {
            return vec![];
        };
        let w = self.cfg.match_window;
        nearest(&book.free_fills, t, w, self.cfg.max_candidates, |f| {
            self.fills[&f].ev.qty.raw() <= max_qty
        })
    }

    /// Find a set of fills (from `cands`, plus `fixed` if given) whose quantities sum to
    /// `need` and whose notional is within `tol` of `target`. The smallest set size wins;
    /// two solutions of that size is `Ambiguous`. The DFS is capped at
    /// `Config::search_budget` nodes, which keeps worst-case latency bounded on dense
    /// books; exhausting it is reported as `Exhausted` and nothing is matched.
    fn subset_search(
        &mut self,
        cands: &[u64],
        fixed: Option<u64>,
        need: i64,
        target: i128,
        tol: i128,
    ) -> Search {
        self.stats.subset_searches += 1;
        let (mut need, mut target, mut base) = (need, target, 0usize);
        if let Some(f) = fixed {
            let e = &self.fills[&f].ev;
            need -= e.qty.raw();
            target -= e.notional().raw();
            base = 1;
            if need < 0 {
                return Search::None;
            }
            if need == 0 {
                return if target.abs() <= tol {
                    Search::Unique(vec![f])
                } else {
                    Search::None
                };
            }
        }
        if need <= 0 || cands.is_empty() {
            return Search::None;
        }
        // Sort by qty desc (ties by id) so prefix bounds prune effectively.
        let mut items: Vec<(i64, i128, u64)> = cands
            .iter()
            .filter(|&&f| Some(f) != fixed)
            .map(|f| {
                let e = &self.fills[f].ev;
                (e.qty.raw(), e.notional().raw(), *f)
            })
            .collect();
        items.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.2.cmp(&b.2)));
        let max_k = self.cfg.max_split.saturating_sub(base).min(items.len());
        let mut budget = self.cfg.search_budget;
        for k in 1..=max_k {
            let mut found: Vec<Vec<usize>> = Vec::new();
            let mut stack = Vec::with_capacity(k);
            let mut ctx = Dfs {
                items: &items,
                k,
                target,
                tol,
                budget: &mut budget,
                stack: &mut stack,
                found: &mut found,
            };
            ctx.run(0, need, 0);
            let ids = |v: &Vec<usize>| {
                let mut r: Vec<u64> = fixed.into_iter().collect();
                r.extend(v.iter().map(|&i| items[i].2));
                r
            };
            match found.len() {
                0 if budget == 0 => {
                    self.stats.search_exhausted += 1;
                    return Search::Exhausted;
                }
                0 => continue,
                1 if budget > 0 => return Search::Unique(ids(&found[0])),
                1 => {
                    self.stats.search_exhausted += 1;
                    return Search::Exhausted;
                }
                _ => return Search::Ambiguous(ids(&found[0])),
            }
        }
        Search::None
    }

    /// Try to complete internal `id`. With `fixed`, only allocations that include that
    /// (newly available) fill are searched: any allocation without it was already tried.
    fn try_match_internal(&mut self, id: u64, fixed: Option<u64>) -> bool {
        let Some(rec) = self.internals.get(&id) else {
            return false;
        };
        if rec.status != Status::Open {
            return false;
        }
        // An ambiguous booking gets a full search: the new fill may break the tie.
        let fixed = if rec.ambiguous { None } else { fixed };
        let (key, t, qty, notional) = (
            rec.ev.key(),
            rec.ev.event_time,
            rec.ev.qty,
            rec.ev.notional(),
        );
        let claimed = self.claimed_fills(id, key);
        let cq: i64 = claimed.iter().map(|f| self.fills[f].ev.qty.raw()).sum();
        let cn: i128 = claimed
            .iter()
            .map(|f| self.fills[f].ev.notional().raw())
            .sum();
        let need = qty.raw() - cq;
        let tol = self.tol(qty);
        if need < 0 {
            return false;
        }
        if !claimed.is_empty() {
            // The broker is echoing our id for this order: allocate by reference only.
            // Topping up with unreferenced fills could steal another order's fill that
            // merely looks identical (same key, qty and price), so we wait instead.
            if need == 0 && (cn - notional.raw()).abs() <= tol {
                self.do_match(id, claimed, MatchKind::ByRef);
                return true;
            }
            return false;
        }
        let cands = self.candidates(key, t, need);
        match self.subset_search(&cands, fixed, need, notional.raw(), tol) {
            Search::Unique(s) => {
                let kind = if s.len() == 1 {
                    MatchKind::Exact
                } else {
                    MatchKind::Split
                };
                self.do_match(id, s, kind);
                true
            }
            Search::Ambiguous(_) => {
                self.internals.get_mut(&id).unwrap().ambiguous = true;
                false
            }
            Search::None if fixed.is_none() => {
                self.internals.get_mut(&id).unwrap().ambiguous = false;
                false
            }
            Search::None | Search::Exhausted => false,
        }
    }

    /// A fill became available: offer it to the internal it references, or to open
    /// internals in its key/window (oldest first).
    fn retry_fill(&mut self, fid: u64) {
        let Some(rec) = self.fills.get(&fid) else {
            return;
        };
        if rec.status != Status::Open {
            return;
        }
        let (key, t, oref) = (rec.ev.key(), rec.ev.event_time, rec.ev.order_ref);
        if oref != 0 {
            self.try_match_internal(oref, None);
            return;
        }
        let Some(book) = self.books.get(&key) else {
            return;
        };
        let lo = t.saturating_sub(self.cfg.match_window);
        let hi = t.saturating_add(self.cfg.match_window);
        let fq = rec.ev.qty;
        let _ = (lo, hi);
        let ids = nearest(
            &book.internals,
            t,
            self.cfg.match_window,
            self.cfg.max_internal_tries,
            |i| self.internals[&i].ev.qty >= fq,
        );
        for i in ids {
            if self.fills[&fid].status != Status::Open {
                break;
            }
            self.try_match_internal(i, Some(fid));
        }
    }

    fn do_match(&mut self, internal: u64, fills: Vec<u64>, kind: MatchKind) {
        let mid = self.next_match_id;
        self.next_match_id += 1;
        self.unindex_internal(internal);
        let irec = self.internals.get_mut(&internal).unwrap();
        irec.status = Status::Matched(mid);
        let inot = irec.ev.notional();
        let mut max_t = irec.ev.event_time;
        let mut fnot = Notional(0);
        for &f in &fills {
            self.unindex_fill(f);
            let r = self.fills.get_mut(&f).unwrap();
            r.status = Status::Matched(mid);
            fnot += r.ev.notional();
            max_t = max_t.max(r.ev.event_time);
        }
        let gc_at = max_t.saturating_add(self.cfg.retention);
        self.timers.insert((gc_at, Timer::GcMatch(mid)));
        self.matches.insert(
            mid,
            MatchRec {
                internal,
                fills: fills.clone(),
                gc_at,
            },
        );
        self.stats.matches += 1;
        self.emit(Outcome::Matched {
            match_id: mid,
            internal,
            fills,
            kind,
            notional_diff: fnot.raw() - inot.raw(),
        });
        // Consuming free fills can resolve a neighbour's ambiguity.
        let free: Vec<(Key, Nanos)> = self.matches[&mid]
            .fills
            .iter()
            .map(|f| &self.fills[f].ev)
            .filter(|e| e.order_ref == 0)
            .map(|e| (e.key(), e.event_time))
            .collect();
        for (key, t) in free {
            self.retry_ambiguous_near(key, t);
        }
    }

    /// Re-run a full search for ambiguous bookings near `t` after the free-fill pool changed.
    fn retry_ambiguous_near(&mut self, key: Key, t: Nanos) {
        let Some(book) = self.books.get(&key) else {
            return;
        };
        let ids = nearest(
            &book.internals,
            t,
            self.cfg.match_window,
            self.cfg.max_internal_tries,
            |i| self.internals[&i].ambiguous,
        );
        for i in ids {
            self.try_match_internal(i, None);
        }
    }

    /// Undo a match. Members are reopened (indexed, with fresh deadlines). Returns the fills.
    fn unmatch(&mut self, mid: u64, reason: UnmatchReason) -> Vec<u64> {
        let m = self.matches.remove(&mid).expect("unknown match");
        self.stats.unmatches += 1;
        self.emit(Outcome::Unmatched {
            match_id: mid,
            internal: m.internal,
            fills: m.fills.clone(),
            reason,
        });
        self.open_internal(m.internal);
        for &f in &m.fills {
            self.open_fill(f);
        }
        m.fills
    }

    /// Invalidate a break; members it closed become open again. Returns reopened fills.
    fn reopen(&mut self, bid: u64) -> Vec<u64> {
        let Some(b) = self.breaks.remove(&bid) else {
            return vec![];
        };
        self.stats.reopened += 1;
        self.emit(Outcome::Reopened { break_id: bid });
        if let Some(i) = b.internal {
            if self.internals.get(&i).map(|r| r.status) == Some(Status::Broken(bid)) {
                self.open_internal(i);
            }
        }
        let mut out = Vec::new();
        for &f in &b.fills {
            if self.fills.get(&f).map(|r| r.status) == Some(Status::Broken(bid)) {
                self.open_fill(f);
                out.push(f);
            }
        }
        for &f in &b.venue_fills {
            if let Some(r) = self.fills.get_mut(&f) {
                if r.venue == Venue::Broken(bid) {
                    r.venue = Venue::Pending;
                }
            }
            self.schedule_venue(f);
            self.link_venue_from_fill(f);
        }
        if let Some(p) = b.print {
            let dl = self.deadline_for(self.prints.get(&p).map(|r| r.ev.event_time).unwrap_or(0));
            if let Some(r) = self.prints.get_mut(&p) {
                if r.status == Status::Broken(bid) {
                    r.status = Status::Open;
                    r.deadline = dl;
                    self.timers.insert((dl, Timer::PrintDeadline(p)));
                }
            }
        }
        out
    }

    // ---------------------------------------------------------------- venue

    fn schedule_venue(&mut self, fid: u64) {
        let t = self.fills[&fid].ev.event_time;
        let dl = self.deadline_for(t);
        self.fills.get_mut(&fid).unwrap().venue_deadline = dl;
        self.timers.insert((dl, Timer::VenueDeadline(fid)));
    }

    fn link_venue_from_fill(&mut self, fid: u64) {
        let vref = self.fills[&fid].ev.venue_ref;
        if self.fills[&fid].venue == Venue::Pending && self.fills[&fid].venue_deadline == 0 {
            self.schedule_venue(fid);
        }
        if vref == 0 {
            return;
        }
        self.venue_index.insert(vref, fid);
        // A late confirmation resolves the print's MissingBrokerConfirm break.
        if let Some(Status::Broken(b)) = self.prints.get(&vref).map(|p| p.status) {
            self.reopen(b);
        }
        if let Some(p) = self.prints.get(&vref) {
            if p.status == Status::Open && p.linked_fill == 0 {
                self.link(fid, vref);
            }
        }
    }

    /// Detach `fid` from print `pid`. If the print's deadline already passed while it was
    /// linked, re-arm it so a missing confirmation is still reported.
    fn unlink_print(&mut self, pid: u64, fid: u64) {
        let Some(p) = self.prints.get(&pid) else {
            return;
        };
        if p.linked_fill != fid {
            return;
        }
        let (status, t, old) = (p.status, p.ev.event_time, p.deadline);
        let dl = self.deadline_for(t);
        let p = self.prints.get_mut(&pid).unwrap();
        p.linked_fill = 0;
        if status == Status::Open && old < self.watermark {
            p.deadline = dl;
            self.timers.insert((dl, Timer::PrintDeadline(pid)));
        }
    }

    fn link(&mut self, fid: u64, pid: u64) {
        let Some(f) = self.fills.get_mut(&fid) else {
            return;
        };
        if f.status == Status::Cancelled || f.venue != Venue::Pending {
            return;
        }
        f.venue = Venue::Linked(pid);
        self.prints.get_mut(&pid).unwrap().linked_fill = fid;
    }

    // --------------------------------------------------------------- timers

    fn advance(&mut self) {
        let wm = self.max_time.saturating_sub(self.cfg.allowed_lateness);
        if wm > self.watermark {
            self.watermark = wm;
            self.fire_timers(true);
        }
        // Prune the dedupe table one time bucket at a time. Entries older than the
        // horizon can never be consulted again: such events are rejected as LateEvent.
        let horizon = self.watermark.saturating_sub(self.cfg.retention);
        while let Some(entry) = self.seen_buckets.first_entry() {
            if (*entry.key() + 1) * SEEN_BUCKET > horizon {
                break;
            }
            for k in entry.remove() {
                self.seen.remove(&k);
            }
        }
    }

    fn fire_timers(&mut self, include_gc: bool) {
        while let Some(&(dl, timer)) = self.timers.first() {
            if dl >= self.watermark && self.watermark != Nanos::MAX {
                break;
            }
            self.timers.pop_first();
            match timer {
                Timer::InternalDeadline(id) => self.expire_internal(id, dl),
                Timer::FillDeadline(id) => self.expire_fill(id, dl),
                Timer::VenueDeadline(id) => self.expire_venue(id, dl),
                Timer::PrintDeadline(id) => self.expire_print(id, dl),
                Timer::GcMatch(m) if include_gc => self.gc_match(m),
                Timer::GcBreak(b) if include_gc => self.gc_break(b),
                Timer::GcRecord(s, id) if include_gc => self.gc_record(s, id),
                _ => {}
            }
        }
    }

    fn new_break(
        &mut self,
        rec: BreakRec,
        kind: BreakKind,
        key: Option<Key>,
        eq: i64,
        aq: i64,
        nd: i128,
    ) -> u64 {
        let bid = self.next_break_id;
        self.next_break_id += 1;
        self.stats.breaks += 1;
        let mut t = Nanos::MIN;
        if let Some(i) = rec.internal {
            let r = self.internals.get_mut(&i).unwrap();
            if kind != BreakKind::UnverifiedFill && kind != BreakKind::VenueMismatch {
                r.status = Status::Broken(bid);
            }
            t = t.max(r.ev.event_time);
        }
        for &f in &rec.fills {
            let r = self.fills.get_mut(&f).unwrap();
            r.status = Status::Broken(bid);
            t = t.max(r.ev.event_time);
        }
        for &f in &rec.venue_fills {
            let r = self.fills.get_mut(&f).unwrap();
            r.venue = Venue::Broken(bid);
            t = t.max(r.ev.event_time);
        }
        if let Some(p) = rec.print {
            let r = self.prints.get_mut(&p).unwrap();
            if kind == BreakKind::MissingBrokerConfirm {
                r.status = Status::Broken(bid);
            }
            t = t.max(r.ev.event_time);
        }
        let mut fills = rec.fills.clone();
        for f in &rec.venue_fills {
            if !fills.contains(f) {
                fills.push(*f);
            }
        }
        self.emit(Outcome::Break {
            break_id: bid,
            kind,
            key,
            internal: rec.internal,
            fills,
            print: rec.print,
            expected_qty: eq,
            actual_qty: aq,
            notional_diff: nd,
            source: None,
            event_id: None,
        });
        self.breaks.insert(bid, rec);
        let gc_at = t.saturating_add(self.cfg.retention);
        self.timers.insert((gc_at, Timer::GcBreak(bid)));
        bid
    }

    fn expire_internal(&mut self, id: u64, dl: Nanos) {
        let Some(rec) = self.internals.get(&id) else {
            return;
        };
        if rec.status != Status::Open || rec.deadline != dl {
            return;
        }
        let (key, t, qty, notional, ambiguous) = (
            rec.ev.key(),
            rec.ev.event_time,
            rec.ev.qty,
            rec.ev.notional(),
            rec.ambiguous,
        );
        let claimed = self.claimed_fills(id, key);
        self.unindex_internal(id);
        let (kind, fills, aq, nd) = if !claimed.is_empty() {
            let cq: i64 = claimed.iter().map(|f| self.fills[f].ev.qty.raw()).sum();
            let cn: i128 = claimed
                .iter()
                .map(|f| self.fills[f].ev.notional().raw())
                .sum();
            let kind = if cq < qty.raw() {
                BreakKind::QtyMismatch
            } else if cq > qty.raw() {
                BreakKind::Overfill
            } else {
                BreakKind::PriceMismatch
            };
            (kind, claimed, cq, cn - notional.raw())
        } else if ambiguous {
            (BreakKind::Ambiguous, vec![], 0, 0)
        } else {
            // Near-match diagnostics: find the most plausible counterpart to explain the break.
            // Only use fills no other open booking could still claim, so a diagnosis never
            // steals evidence from a trade that may yet match.
            let contested = self.books.get(&key).is_some_and(|b| {
                let lo = t.saturating_sub(2 * self.cfg.match_window);
                let hi = t.saturating_add(2 * self.cfg.match_window);
                b.internals
                    .range((lo, 0)..=(hi, u64::MAX))
                    .any(|&(_, i)| i != id)
            });
            let cands = if contested {
                vec![]
            } else {
                self.candidates(key, t, i64::MAX)
            };
            let same_qty: Vec<u64> = cands
                .iter()
                .copied()
                .filter(|f| self.fills[f].ev.qty == qty)
                .collect();
            if let Some(&f) = same_qty.first() {
                let n = self.fills[&f].ev.notional().raw();
                (
                    BreakKind::PriceMismatch,
                    vec![f],
                    qty.raw(),
                    n - notional.raw(),
                )
            } else {
                let le: Vec<u64> = cands
                    .iter()
                    .copied()
                    .filter(|f| self.fills[f].ev.qty <= qty)
                    .collect();
                match self.subset_search(&le, None, qty.raw(), notional.raw(), i128::MAX / 4) {
                    Search::Unique(s) | Search::Ambiguous(s) => {
                        let n: i128 = s.iter().map(|f| self.fills[f].ev.notional().raw()).sum();
                        (BreakKind::PriceMismatch, s, qty.raw(), n - notional.raw())
                    }
                    Search::None | Search::Exhausted => {
                        // Unreferenced fills in the window that together fall short of the
                        // booking: most plausibly a partial confirmation.
                        let total: i64 = le.iter().map(|f| self.fills[f].ev.qty.raw()).sum();
                        if !le.is_empty() && total < qty.raw() {
                            let n: i128 =
                                le.iter().map(|f| self.fills[f].ev.notional().raw()).sum();
                            (BreakKind::QtyMismatch, le, total, n - notional.raw())
                        } else {
                            (BreakKind::MissingConfirmation, vec![], 0, 0)
                        }
                    }
                }
            }
        };
        for &f in &fills {
            self.unindex_fill(f);
        }
        let rec = BreakRec {
            internal: Some(id),
            fills,
            venue_fills: vec![],
            print: None,
        };
        self.new_break(rec, kind, Some(key), qty.raw(), aq, nd);
        let _ = (t, dl);
    }

    fn expire_fill(&mut self, id: u64, dl: Nanos) {
        let Some(rec) = self.fills.get(&id) else {
            return;
        };
        if rec.status != Status::Open || rec.deadline != dl {
            return;
        }
        let (key, t, qty, oref) = (
            rec.ev.key(),
            rec.ev.event_time,
            rec.ev.qty,
            rec.ev.order_ref,
        );
        if oref != 0 {
            // Defer to the referenced internal's deadline if it is still open in the same key.
            if let Some(i) = self.internals.get(&oref) {
                if i.status == Status::Open && i.ev.key() == key {
                    let idl = i.deadline;
                    let r = self.fills.get_mut(&id).unwrap();
                    r.deadline = idl;
                    self.timers.insert((idl, Timer::FillDeadline(id)));
                    return;
                }
            }
        }
        if oref == 0 {
            // An unreferenced fill may be the evidence that explains a nearby booking's
            // break; keep it alive until every open booking it could belong to has expired.
            let lo = t.saturating_sub(self.cfg.match_window);
            let hi = t.saturating_add(self.cfg.match_window);
            let later = self.books.get(&key).and_then(|b| {
                b.internals
                    .range((lo, 0)..=(hi, u64::MAX))
                    .map(|(_, i)| self.internals[i].deadline)
                    .filter(|&d| d > dl)
                    .max()
            });
            if let Some(idl) = later {
                // Fire strictly after the internal (timers at equal deadlines run internals first).
                let r = self.fills.get_mut(&id).unwrap();
                r.deadline = idl;
                self.timers.insert((idl, Timer::FillDeadline(id)));
                return;
            }
        }
        self.unindex_fill(id);
        let rec = BreakRec {
            internal: None,
            fills: vec![id],
            venue_fills: vec![],
            print: None,
        };
        self.new_break(rec, BreakKind::UnbookedFill, Some(key), 0, qty.raw(), 0);
    }

    fn expire_venue(&mut self, id: u64, dl: Nanos) {
        let Some(rec) = self.fills.get(&id) else {
            return;
        };
        if rec.venue_deadline != dl || rec.status == Status::Cancelled {
            return;
        }
        let key = rec.ev.key();
        match rec.venue {
            Venue::Linked(p) if self.prints.contains_key(&p) => {
                let pe = &self.prints[&p].ev;
                let fe = &rec.ev;
                if pe.qty == fe.qty
                    && pe.price == fe.price
                    && pe.symbol == fe.symbol
                    && pe.side == fe.side
                {
                    self.fills.get_mut(&id).unwrap().venue = Venue::Verified;
                    self.stats.venue_verified += 1;
                } else {
                    let (eq, aq) = (fe.qty.raw(), pe.qty.raw());
                    let nd = pe.notional().raw() - fe.notional().raw();
                    let br = BreakRec {
                        internal: None,
                        fills: vec![],
                        venue_fills: vec![id],
                        print: Some(p),
                    };
                    self.new_break(br, BreakKind::VenueMismatch, Some(key), eq, aq, nd);
                }
            }
            Venue::Pending | Venue::Linked(_) => {
                let q = rec.ev.qty.raw();
                let br = BreakRec {
                    internal: None,
                    fills: vec![],
                    venue_fills: vec![id],
                    print: None,
                };
                self.new_break(br, BreakKind::UnverifiedFill, Some(key), q, 0, 0);
            }
            Venue::Verified | Venue::Broken(_) => {}
        }
    }

    fn expire_print(&mut self, id: u64, dl: Nanos) {
        let Some(rec) = self.prints.get(&id) else {
            return;
        };
        if rec.status != Status::Open || rec.deadline != dl {
            return;
        }
        let gc = rec.ev.event_time.saturating_add(self.cfg.retention);
        if rec.linked_fill == 0 {
            let (key, q) = (rec.ev.key(), rec.ev.qty.raw());
            let br = BreakRec {
                internal: None,
                fills: vec![],
                venue_fills: vec![],
                print: Some(id),
            };
            self.new_break(br, BreakKind::MissingBrokerConfirm, Some(key), 0, q, 0);
        }
        self.timers
            .insert((gc.max(dl), Timer::GcRecord(Source::Exchange, id)));
    }

    // ------------------------------------------------------------------- gc

    /// Earliest event time at which a record may be forgotten: past retention and with
    /// no deadline of its own still pending.
    fn quiescent_at(&self, r: &Rec) -> Nanos {
        r.ev.event_time
            .saturating_add(self.cfg.retention)
            .max(r.deadline.saturating_add(1))
            .max(r.venue_deadline.saturating_add(1))
    }

    /// GC of a decided group is all-or-nothing, and is postponed (re-armed) while any
    /// member still has a pending deadline.
    fn gc_match(&mut self, mid: u64) {
        let Some(m) = self.matches.get(&mid) else {
            return;
        };
        let mut at = self
            .internals
            .get(&m.internal)
            .map_or(Nanos::MIN, |r| self.quiescent_at(r));
        for f in &m.fills {
            if let Some(r) = self.fills.get(f) {
                at = at.max(self.quiescent_at(r));
            }
        }
        if at >= self.watermark && self.watermark != Nanos::MAX {
            self.timers.insert((at, Timer::GcMatch(mid)));
            return;
        }
        let m = self.matches.remove(&mid).unwrap();
        self.stats.gc_records += 1 + m.fills.len() as u64;
        self.internals.remove(&m.internal);
        for f in m.fills {
            self.drop_fill(f);
        }
    }

    fn gc_break(&mut self, bid: u64) {
        let Some(b) = self.breaks.get(&bid) else {
            return;
        };
        let st = Status::Broken(bid);
        let internal = b
            .internal
            .filter(|i| self.internals.get(i).is_some_and(|r| r.status == st));
        let fills: Vec<u64> = b
            .fills
            .iter()
            .copied()
            .filter(|f| self.fills.get(f).is_some_and(|r| r.status == st))
            .collect();
        let print = b
            .print
            .filter(|p| self.prints.get(p).is_some_and(|r| r.status == st));
        let mut at = Nanos::MIN;
        if let Some(i) = internal {
            at = at.max(self.quiescent_at(&self.internals[&i]));
        }
        for f in &fills {
            at = at.max(self.quiescent_at(&self.fills[f]));
        }
        if let Some(p) = print {
            at = at.max(self.quiescent_at(&self.prints[&p]));
        }
        if at >= self.watermark && self.watermark != Nanos::MAX {
            self.timers.insert((at, Timer::GcBreak(bid)));
            return;
        }
        // Venue-only members keep their own records (they may be matched); only the
        // break entry goes.
        self.breaks.remove(&bid);
        if let Some(i) = internal {
            self.internals.remove(&i);
            self.stats.gc_records += 1;
        }
        for f in fills {
            self.drop_fill(f);
            self.stats.gc_records += 1;
        }
        if let Some(p) = print {
            self.prints.remove(&p);
            self.stats.gc_records += 1;
        }
    }

    fn drop_fill(&mut self, f: u64) {
        if let Some(r) = self.fills.remove(&f) {
            if r.ev.venue_ref != 0 && self.venue_index.get(&r.ev.venue_ref) == Some(&f) {
                self.venue_index.remove(&r.ev.venue_ref);
            }
            if let Venue::Linked(p) = r.venue {
                if let Some(pr) = self.prints.get_mut(&p) {
                    if pr.linked_fill == f {
                        pr.linked_fill = 0;
                    }
                }
            }
        }
    }

    /// Cancelled records and settled prints are collected individually.
    fn gc_record(&mut self, s: Source, id: u64) {
        let rec = match s {
            Source::Internal => self.internals.get(&id),
            Source::Broker => self.fills.get(&id),
            Source::Exchange => self.prints.get(&id),
        };
        let Some(rec) = rec else { return };
        let collectible = match (s, rec.status) {
            (_, Status::Cancelled) => true,
            (Source::Exchange, Status::Open) => true,
            _ => false, // matched/broken records are collected with their group
        };
        if !collectible {
            return;
        }
        let mut at = self.quiescent_at(rec);
        // A print is evidence for its linked fill's venue check: keep it until that runs.
        if s == Source::Exchange && rec.linked_fill != 0 {
            if let Some(f) = self.fills.get(&rec.linked_fill) {
                if f.venue == Venue::Linked(id) {
                    at = at.max(f.venue_deadline.saturating_add(1));
                }
            }
        }
        if at >= self.watermark && self.watermark != Nanos::MAX {
            self.timers.insert((at, Timer::GcRecord(s, id)));
            return;
        }
        self.stats.gc_records += 1;
        match s {
            Source::Internal => {
                self.internals.remove(&id);
            }
            Source::Broker => self.drop_fill(id),
            Source::Exchange => {
                self.prints.remove(&id);
            }
        }
    }

    fn emit(&mut self, outcome: Outcome) {
        self.out_seq += 1;
        self.cur.push(Output {
            seq: self.out_seq,
            input_seq: self.input_seq,
            outcome,
        });
    }

    // ------------------------------------------------------------ snapshots

    /// Serialize the full engine state.
    pub fn snapshot(&self) -> Vec<u8> {
        bincode::serialize(self).expect("engine state is serializable")
    }

    pub fn restore(bytes: &[u8]) -> Result<Self, bincode::Error> {
        bincode::deserialize(bytes)
    }
}

/// Ids from a `(time, id)` set within `t ± window` satisfying `keep`, nearest to `t`
/// first (ties: earlier time, then lower id), at most `limit` of them.
fn nearest(
    set: &BTreeSet<(Nanos, u64)>,
    t: Nanos,
    window: Nanos,
    limit: usize,
    mut keep: impl FnMut(u64) -> bool,
) -> Vec<u64> {
    let lo = t.saturating_sub(window);
    let hi = t.saturating_add(window);
    let mut left = set.range((lo, 0)..(t, 0)).rev().peekable();
    let mut right = set.range((t, 0)..=(hi, u64::MAX)).peekable();
    let mut out = Vec::with_capacity(limit.min(16));
    while out.len() < limit {
        let pick_left = match (left.peek(), right.peek()) {
            (None, None) => break,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some(&&(lt, _)), Some(&&(rt, _))) => (t - lt) <= (rt - t),
        };
        let &(_, id) = if pick_left {
            left.next().unwrap()
        } else {
            right.next().unwrap()
        };
        if keep(id) {
            out.push(id);
        }
    }
    out
}

struct Dfs<'a> {
    items: &'a [(i64, i128, u64)],
    k: usize,
    target: i128,
    tol: i128,
    budget: &'a mut u32,
    stack: &'a mut Vec<usize>,
    found: &'a mut Vec<Vec<usize>>,
}

impl Dfs<'_> {
    fn run(&mut self, start: usize, need: i64, not_acc: i128) {
        if self.found.len() >= 2 || *self.budget == 0 {
            return;
        }
        *self.budget -= 1;
        let slots = self.k - self.stack.len();
        if slots == 0 {
            if need == 0 && (not_acc - self.target).abs() <= self.tol {
                self.found.push(self.stack.clone());
            }
            return;
        }
        let items = self.items;
        for i in start..items.len() {
            if items.len() - i < slots {
                break;
            }
            let q = items[i].0;
            // Sorted by qty descending: if `slots` copies of this qty cannot reach
            // `need`, no later item can either.
            if (q as i128) * (slots as i128) < need as i128 {
                break;
            }
            if q > need || (slots == 1 && q != need) {
                continue;
            }
            self.stack.push(i);
            self.run(i + 1, need - q, not_acc + items[i].1);
            self.stack.pop();
            if self.found.len() >= 2 || *self.budget == 0 {
                return;
            }
        }
    }
}
