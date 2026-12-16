//! Seeded synthetic workload generator for ClearMatch.
//!
//! Produces a realistic, *labeled* stream of internal bookings, broker
//! confirmations and exchange prints, delivered out of order, with
//! deliberately injected errors. The ground-truth labels let us measure how
//! well the engine detects what was injected (see [`evaluate`]).
//!
//! Everything is driven by a ChaCha RNG seeded from [`GenConfig::seed`], so a
//! given config always yields the identical event stream.

use clearmatch_core::{
    Action, BreakKind, Event, Nanos, Outcome, Output, Price, Qty, Side, Source, Symbol,
};
use rand::{seq::SliceRandom, Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const MS: Nanos = 1_000_000;

/// Probabilities are per internal trade unless noted.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GenConfig {
    pub seed: u64,
    /// Number of internal parent trades.
    pub trades: usize,
    pub symbols: usize,
    pub accounts: u32,
    /// Internal trades per second of event time.
    pub rate_per_sec: f64,
    /// Probability that broker fills echo our order id.
    pub ref_rate: f64,
    /// Max broker fills per parent.
    pub max_fills: usize,
    /// Probability any single event is re-delivered (per event).
    pub dup_rate: f64,
    pub price_break: f64,
    pub qty_break: f64,
    pub missing_confirm: f64,
    /// Extra broker fills with no booking, as a fraction of `trades`.
    pub unbooked: f64,
    /// Internal booked with wrong qty, then amended.
    pub internal_amend: f64,
    /// Internal booked to wrong account, cancelled, rebooked under a new id.
    pub cancel_rebook: f64,
    /// A broker fill sent with a wrong price, then amended.
    pub broker_amend: f64,
    /// Per fill: exchange print never arrives.
    pub missing_print: f64,
    /// Per fill: exchange print disagrees on price.
    pub venue_mismatch: f64,
}

impl Default for GenConfig {
    fn default() -> Self {
        GenConfig {
            seed: 42,
            trades: 100_000,
            symbols: 200,
            accounts: 50,
            rate_per_sec: 5_000.0,
            ref_rate: 0.6,
            max_fills: 5,
            dup_rate: 0.02,
            price_break: 0.01,
            qty_break: 0.01,
            missing_confirm: 0.005,
            unbooked: 0.005,
            internal_amend: 0.02,
            cancel_rebook: 0.005,
            broker_amend: 0.01,
            missing_print: 0.003,
            venue_mismatch: 0.002,
        }
    }
}

impl GenConfig {
    /// A clean workload: no injected errors, no duplicates.
    pub fn clean(seed: u64, trades: usize) -> Self {
        GenConfig {
            seed,
            trades,
            dup_rate: 0.0,
            price_break: 0.0,
            qty_break: 0.0,
            missing_confirm: 0.0,
            unbooked: 0.0,
            internal_amend: 0.0,
            cancel_rebook: 0.0,
            broker_amend: 0.0,
            missing_print: 0.0,
            venue_mismatch: 0.0,
            ..Default::default()
        }
    }
}

/// What the engine *should* conclude about an internal trade.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Expect {
    Match,
    PriceBreak,
    QtyBreak,
    MissingConfirmation,
    /// Cancelled; should end neither matched nor broken.
    Cancelled,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Truth {
    pub internal: BTreeMap<u64, Expect>,
    pub unbooked_fills: BTreeSet<u64>,
    pub unverified_fills: BTreeSet<u64>,
    pub venue_mismatch_fills: BTreeSet<u64>,
    /// Prints whose broker confirmation was withheld.
    pub orphan_prints: BTreeSet<u64>,
    pub duplicates: u64,
}

pub struct Dataset {
    /// In arrival order.
    pub events: Vec<Event>,
    pub truth: Truth,
}

struct Ids {
    internal: u64,
    fill: u64,
    print: u64,
    ev: [u64; 3],
}

impl Ids {
    fn ev(&mut self, s: Source) -> u64 {
        let i = s as usize;
        self.ev[i] += 1;
        self.ev[i]
    }
}

/// Fill price grid: 0.0001.
const TICK: i64 = 100;

pub fn generate(cfg: &GenConfig) -> Dataset {
    let mut rng = ChaCha8Rng::seed_from_u64(cfg.seed);
    let symbols: Vec<Symbol> = (0..cfg.symbols)
        .map(|i| Symbol::new(&format!("S{i:04}")))
        .collect();
    let mut px: Vec<i64> = (0..cfg.symbols)
        .map(|_| rng.gen_range(20..500) * 1_000_000)
        .collect();
    let mut ids = Ids {
        internal: 0,
        fill: 0,
        print: 0,
        ev: [0; 3],
    };
    let mut truth = Truth::default();
    // (arrival time, tiebreak, event)
    let mut out: Vec<(Nanos, u64, Event)> = Vec::new();
    let mut tie = 0u64;
    let mut push = |out: &mut Vec<(Nanos, u64, Event)>, arrival: Nanos, ev: Event| {
        tie += 1;
        out.push((arrival, tie, ev));
    };

    let base_t: Nanos = 1_000_000_000;
    let step = (1e9 / cfg.rate_per_sec) as Nanos;

    for n in 0..cfg.trades {
        let t = base_t + n as Nanos * step + rng.gen_range(0..step.max(1));
        let si = rng.gen_range(0..cfg.symbols);
        let sym = symbols[si];
        // Random walk the symbol price.
        px[si] = (px[si] + rng.gen_range(-5..=5) * 10_000).max(1_000_000);
        let mid = px[si];
        let account = rng.gen_range(1..=cfg.accounts);
        let side = if rng.gen_bool(0.5) {
            Side::Buy
        } else {
            Side::Sell
        };

        // Broker fills: executed in the second before the parent is booked.
        let k = rng.gen_range(1..=cfg.max_fills);
        let lot = rng.gen_bool(0.6);
        let mut fills: Vec<(Nanos, i64, i64)> = (0..k)
            .map(|_| {
                let q = if lot {
                    rng.gen_range(1..=20) * 100
                } else {
                    rng.gen_range(1..=2_500)
                };
                let p = mid + rng.gen_range(-500..=500) * TICK;
                (t - rng.gen_range(0..1_000) * MS, q, p)
            })
            .collect();
        fills.sort();
        let qty: i64 = fills.iter().map(|f| f.1).sum();
        let notional: i128 = fills.iter().map(|f| f.1 as i128 * f.2 as i128).sum();
        // Internal books the average price rounded to the micro (half away from zero).
        let avg = ((notional * 2 + qty as i128) / (2 * qty as i128)) as i64;

        ids.internal += 1;
        let iid = ids.internal;
        let echo_ref = rng.gen_bool(cfg.ref_rate);

        // Choose at most one internal-level injection.
        let r: f64 = rng.gen();
        let mut acc = 0.0;
        let mut pick = |p: f64| {
            acc += p;
            r < acc
        };
        let inj = if pick(cfg.price_break) {
            Expect::PriceBreak
        } else if pick(cfg.qty_break) {
            Expect::QtyBreak
        } else if pick(cfg.missing_confirm) {
            Expect::MissingConfirmation
        } else {
            Expect::Match
        };
        let amend = inj == Expect::Match && pick(cfg.internal_amend);
        let rebook = inj == Expect::Match && !amend && pick(cfg.cancel_rebook);
        let broker_amend = inj == Expect::Match && !amend && !rebook && pick(cfg.broker_amend);

        let mk_internal = |ids: &mut Ids, action, id, version, account, qty: i64| Event {
            source: Source::Internal,
            event_id: ids.ev(Source::Internal),
            action,
            id,
            version,
            event_time: t,
            symbol: sym,
            account,
            side,
            qty: Qty(qty),
            price: Price(avg),
            order_ref: 0,
            venue_ref: 0,
        };

        // ---- internal booking(s)
        let internal_delay = rng.gen_range(0..50) * MS;
        let mut final_iid = iid;
        if amend {
            let wrong = mk_internal(&mut ids, Action::New, iid, 1, account, qty * 2);
            push(&mut out, t + internal_delay, wrong);
            let fix = mk_internal(&mut ids, Action::Amend, iid, 2, account, qty);
            push(
                &mut out,
                t + internal_delay + rng.gen_range(100..800) * MS,
                fix,
            );
            truth.internal.insert(iid, Expect::Match);
        } else if rebook {
            let wrong_acct = account % cfg.accounts + 1;
            let wrong = mk_internal(&mut ids, Action::New, iid, 1, wrong_acct, qty);
            push(&mut out, t + internal_delay, wrong.clone());
            let mut cancel = wrong;
            cancel.event_id = ids.ev(Source::Internal);
            cancel.action = Action::Cancel;
            cancel.version = 2;
            let dt = rng.gen_range(100..600) * MS;
            push(&mut out, t + internal_delay + dt, cancel);
            ids.internal += 1;
            final_iid = ids.internal;
            let good = mk_internal(&mut ids, Action::New, final_iid, 1, account, qty);
            push(&mut out, t + internal_delay + dt + 10 * MS, good);
            truth.internal.insert(iid, Expect::Cancelled);
            truth.internal.insert(final_iid, Expect::Match);
        } else {
            let ev = mk_internal(&mut ids, Action::New, iid, 1, account, qty);
            push(&mut out, t + internal_delay, ev);
            truth.internal.insert(iid, inj);
        }

        // ---- broker fills + exchange prints
        let drop_fill = if inj == Expect::QtyBreak {
            if k >= 2 {
                Some(rng.gen_range(0..k))
            } else {
                None
            }
        } else {
            None
        };
        let bad_px_fill = if inj == Expect::PriceBreak {
            Some(rng.gen_range(0..k))
        } else {
            None
        };
        let amend_fill = if broker_amend {
            Some(rng.gen_range(0..k))
        } else {
            None
        };
        for (j, &(ft, q, p)) in fills.iter().enumerate() {
            ids.fill += 1;
            ids.print += 1;
            let (fid, pid) = (ids.fill, ids.print);
            let mut fq = q;
            if inj == Expect::QtyBreak && k == 1 {
                fq = (q / 2).max(1);
                if fq == q {
                    fq = q + 1;
                }
            }
            let mut fp = p;
            if bad_px_fill == Some(j) {
                fp += if rng.gen_bool(0.5) { 500 } else { -500 } * TICK; // +/- $0.05
            }
            let print_ev = Event {
                source: Source::Exchange,
                event_id: ids.ev(Source::Exchange),
                action: Action::New,
                id: pid,
                version: 1,
                event_time: ft,
                symbol: sym,
                account: 0,
                side,
                qty: Qty(q),
                price: Price(if rng.gen_bool(cfg.venue_mismatch) {
                    truth.venue_mismatch_fills.insert(fid);
                    p + 100 * TICK
                } else {
                    p
                }),
                order_ref: 0,
                venue_ref: 0,
            };
            let withhold_fill = inj == Expect::MissingConfirmation || drop_fill == Some(j);
            if rng.gen_bool(cfg.missing_print) && !withhold_fill {
                truth.unverified_fills.insert(fid);
                truth.venue_mismatch_fills.remove(&fid);
            } else {
                if withhold_fill {
                    truth.orphan_prints.insert(pid);
                    truth.venue_mismatch_fills.remove(&fid);
                }
                push(&mut out, ft + rng.gen_range(0..200) * MS, print_ev);
            }
            if withhold_fill {
                continue;
            }
            // Price breaks and qty breaks on a single fill are visible to the venue check too.
            if (bad_px_fill == Some(j) || (inj == Expect::QtyBreak && k == 1))
                && !truth.unverified_fills.contains(&fid)
            {
                truth.venue_mismatch_fills.insert(fid);
            }
            let fill_ev = Event {
                source: Source::Broker,
                event_id: ids.ev(Source::Broker),
                action: Action::New,
                id: fid,
                version: 1,
                event_time: ft,
                symbol: sym,
                account,
                side,
                qty: Qty(fq),
                price: Price(fp),
                order_ref: if echo_ref { final_iid } else { 0 },
                venue_ref: pid,
            };
            let arrival = ft + rng.gen_range(50..1_500) * MS;
            if amend_fill == Some(j) {
                let mut wrong = fill_ev.clone();
                wrong.price = Price(fp + 1_000 * TICK);
                push(&mut out, arrival, wrong);
                let mut fix = fill_ev;
                fix.event_id = ids.ev(Source::Broker);
                fix.action = Action::Amend;
                fix.version = 2;
                push(&mut out, arrival + rng.gen_range(50..400) * MS, fix);
            } else {
                push(&mut out, arrival, fill_ev);
            }
        }

        // ---- unbooked broker fills (no internal trade at all)
        if rng.gen_bool(cfg.unbooked.min(1.0)) {
            ids.fill += 1;
            ids.print += 1;
            let (fid, pid) = (ids.fill, ids.print);
            let q = rng.gen_range(1..=30) * 100;
            let p = mid + rng.gen_range(-500..=500) * TICK;
            let acct = rng.gen_range(1..=cfg.accounts);
            let ft = t + rng.gen_range(0..500) * MS;
            let f = Event {
                source: Source::Broker,
                event_id: ids.ev(Source::Broker),
                action: Action::New,
                id: fid,
                version: 1,
                event_time: ft,
                symbol: sym,
                account: acct,
                side,
                qty: Qty(q),
                price: Price(p),
                order_ref: 0,
                venue_ref: pid,
            };
            let mut pr = f.clone();
            pr.source = Source::Exchange;
            pr.event_id = ids.ev(Source::Exchange);
            pr.id = pid;
            pr.account = 0;
            pr.venue_ref = 0;
            push(&mut out, ft + rng.gen_range(50..1_500) * MS, f);
            push(&mut out, ft + rng.gen_range(0..200) * MS, pr);
            truth.unbooked_fills.insert(fid);
        }
    }

    // ---- duplicate deliveries: identical payload, later arrival.
    if cfg.dup_rate > 0.0 {
        let mut dups = Vec::new();
        for (a, _, ev) in &out {
            if rng.gen_bool(cfg.dup_rate) {
                dups.push((*a + rng.gen_range(1..800) * MS, ev.clone()));
            }
        }
        truth.duplicates = dups.len() as u64;
        for (a, ev) in dups {
            push(&mut out, a, ev);
        }
    }

    out.sort_by_key(|(a, t, _)| (*a, *t));
    // Shuffle exact arrival-time ties deterministically for extra disorder.
    let mut events: Vec<Event> = out.into_iter().map(|(_, _, e)| e).collect();
    for chunk in events.chunks_mut(2) {
        if rng.gen_bool(0.01) {
            chunk.shuffle(&mut rng);
        }
    }
    Dataset { events, truth }
}

// ------------------------------------------------------------------ evaluation

/// Final engine verdict for one internal trade.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Verdict {
    Matched,
    Broken(BreakKind),
    Undecided,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Report {
    pub internals: u64,
    /// Expected Match and engine matched.
    pub true_matches: u64,
    /// Expected Match but engine raised a break (false positive break).
    pub false_breaks: u64,
    /// Expected a break, engine raised one (any kind).
    pub detected_breaks: u64,
    /// Expected a break, engine raised one of the *right* kind.
    pub correctly_classified: u64,
    /// Expected a break but engine matched it (the dangerous error).
    pub false_matches: u64,
    pub undecided: u64,
    pub ambiguous: u64,
    pub expected_breaks: u64,
    pub cancelled_ok: u64,
    pub cancelled_wrong: u64,
    pub unbooked_expected: u64,
    pub unbooked_detected: u64,
    pub venue_expected: u64,
    pub venue_detected: u64,
    pub venue_false: u64,
    pub matched_by_kind: BTreeMap<String, u64>,
    /// "expected -> verdict" counts for injected breaks.
    pub confusion: BTreeMap<String, u64>,
    pub breaks_by_kind: BTreeMap<String, u64>,
}

impl Report {
    pub fn break_recall(&self) -> f64 {
        ratio(self.detected_breaks, self.expected_breaks)
    }
    pub fn break_precision(&self) -> f64 {
        ratio(
            self.detected_breaks,
            self.detected_breaks + self.false_breaks,
        )
    }
    pub fn match_rate(&self) -> f64 {
        ratio(
            self.true_matches,
            self.true_matches + self.false_breaks + self.undecided_expected_match(),
        )
    }
    fn undecided_expected_match(&self) -> u64 {
        0
    }
}

fn ratio(a: u64, b: u64) -> f64 {
    if b == 0 {
        1.0
    } else {
        a as f64 / b as f64
    }
}

/// Compare an output stream against the generator's ground truth.
pub fn evaluate(truth: &Truth, outputs: &[Output]) -> Report {
    let mut verdict: BTreeMap<u64, Verdict> = BTreeMap::new();
    let mut break_members: BTreeMap<u64, (Option<u64>, Vec<u64>, BreakKind)> = BTreeMap::new();
    let mut fill_breaks: BTreeMap<u64, BTreeSet<BreakKind>> = BTreeMap::new();
    let mut rep = Report::default();
    for o in outputs {
        match &o.outcome {
            Outcome::Matched { internal, kind, .. } => {
                verdict.insert(*internal, Verdict::Matched);
                *rep.matched_by_kind.entry(format!("{kind:?}")).or_default() += 1;
            }
            Outcome::Unmatched { internal, .. } => {
                verdict.insert(*internal, Verdict::Undecided);
            }
            Outcome::Break {
                break_id,
                kind,
                internal,
                fills,
                ..
            } => {
                *rep.breaks_by_kind.entry(format!("{kind:?}")).or_default() += 1;
                if let Some(i) = internal {
                    if !matches!(kind, BreakKind::UnverifiedFill | BreakKind::VenueMismatch) {
                        verdict.insert(*i, Verdict::Broken(*kind));
                    }
                }
                for f in fills {
                    fill_breaks.entry(*f).or_default().insert(*kind);
                }
                break_members.insert(*break_id, (*internal, fills.clone(), *kind));
            }
            Outcome::Reopened { break_id } => {
                if let Some((i, fills, kind)) = break_members.remove(break_id) {
                    if let Some(i) = i {
                        if verdict.get(&i) == Some(&Verdict::Broken(kind)) {
                            verdict.insert(i, Verdict::Undecided);
                        }
                    }
                    for f in fills {
                        if let Some(s) = fill_breaks.get_mut(&f) {
                            s.remove(&kind);
                        }
                    }
                }
            }
        }
    }
    for (&id, &exp) in &truth.internal {
        let v = verdict.get(&id).copied().unwrap_or(Verdict::Undecided);
        if exp == Expect::Cancelled {
            if v == Verdict::Undecided {
                rep.cancelled_ok += 1;
            } else {
                rep.cancelled_wrong += 1;
            }
            continue;
        }
        rep.internals += 1;
        if v == Verdict::Broken(BreakKind::Ambiguous) {
            rep.ambiguous += 1;
        }
        if exp != Expect::Match {
            *rep.confusion
                .entry(format!("{exp:?} -> {v:?}"))
                .or_default() += 1;
        }
        match (exp, v) {
            (Expect::Match, Verdict::Matched) => rep.true_matches += 1,
            (Expect::Match, Verdict::Broken(_)) => rep.false_breaks += 1,
            (Expect::Match, _) => rep.undecided += 1,
            (_, Verdict::Matched) => {
                rep.expected_breaks += 1;
                rep.false_matches += 1;
            }
            (e, Verdict::Broken(k)) => {
                rep.expected_breaks += 1;
                rep.detected_breaks += 1;
                let ok = matches!(
                    (e, k),
                    (Expect::PriceBreak, BreakKind::PriceMismatch)
                        | (Expect::QtyBreak, BreakKind::QtyMismatch)
                        | (Expect::MissingConfirmation, BreakKind::MissingConfirmation)
                );
                if ok {
                    rep.correctly_classified += 1;
                }
            }
            (_, _) => {
                rep.expected_breaks += 1;
                rep.undecided += 1;
            }
        }
    }
    rep.unbooked_expected = truth.unbooked_fills.len() as u64;
    rep.unbooked_detected = truth
        .unbooked_fills
        .iter()
        .filter(|f| fill_breaks.get(f).is_some_and(|s| !s.is_empty()))
        .count() as u64;
    let venue_truth: BTreeSet<u64> = truth
        .unverified_fills
        .union(&truth.venue_mismatch_fills)
        .copied()
        .collect();
    rep.venue_expected = venue_truth.len() as u64;
    for (f, kinds) in &fill_breaks {
        let venue =
            kinds.contains(&BreakKind::UnverifiedFill) || kinds.contains(&BreakKind::VenueMismatch);
        if !venue {
            continue;
        }
        if venue_truth.contains(f) {
            rep.venue_detected += 1;
        } else {
            rep.venue_false += 1;
        }
    }
    rep
}
