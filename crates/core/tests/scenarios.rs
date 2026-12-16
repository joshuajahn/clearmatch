//! Hand-written scenarios covering each engine behaviour.

use clearmatch_core::*;

const S: Nanos = 1_000_000_000;

struct B {
    eid: [u64; 3],
}
impl B {
    fn new() -> Self {
        B { eid: [0; 3] }
    }
    #[allow(clippy::too_many_arguments)]
    fn ev(
        &mut self,
        source: Source,
        action: Action,
        id: u64,
        version: u32,
        t: Nanos,
        qty: i64,
        px: &str,
        oref: u64,
        vref: u64,
    ) -> Event {
        self.eid[source as usize] += 1;
        Event {
            source,
            event_id: self.eid[source as usize],
            action,
            id,
            version,
            event_time: t,
            symbol: Symbol::new("AAPL"),
            account: if source == Source::Exchange { 0 } else { 7 },
            side: Side::Buy,
            qty: Qty(qty),
            price: px.parse().unwrap(),
            order_ref: oref,
            venue_ref: vref,
        }
    }
    fn internal(&mut self, id: u64, t: Nanos, qty: i64, px: &str) -> Event {
        self.ev(Source::Internal, Action::New, id, 1, t, qty, px, 0, 0)
    }
    fn fill(&mut self, id: u64, t: Nanos, qty: i64, px: &str, oref: u64) -> Event {
        self.ev(Source::Broker, Action::New, id, 1, t, qty, px, oref, 0)
    }
}

fn run(events: &[Event]) -> Vec<Outcome> {
    let mut e = Engine::new(Config::default());
    let mut out = Vec::new();
    for ev in events {
        e.process(ev, &mut out);
    }
    e.flush(&mut out);
    out.into_iter().map(|o| o.outcome).collect()
}

fn breaks(out: &[Outcome]) -> Vec<BreakKind> {
    out.iter()
        .filter_map(|o| match o {
            Outcome::Break { kind, .. } => Some(*kind),
            _ => None,
        })
        // Venue checks are exercised separately; these scenarios send no prints.
        .filter(|k| *k != BreakKind::UnverifiedFill)
        .collect()
}

fn matched(out: &[Outcome]) -> Vec<(u64, Vec<u64>, MatchKind)> {
    out.iter()
        .filter_map(|o| match o {
            Outcome::Matched {
                internal,
                fills,
                kind,
                ..
            } => Some((*internal, fills.clone(), *kind)),
            _ => None,
        })
        .collect()
}

#[test]
fn exact_match() {
    let mut b = B::new();
    let out = run(&[
        b.internal(1, S, 1000, "200.125"),
        b.fill(10, S, 1000, "200.125", 0),
    ]);
    assert_eq!(matched(&out), vec![(1, vec![10], MatchKind::Exact)]);
    assert!(breaks(&out).is_empty());
}

#[test]
fn readme_split_fill_example() {
    // 1,000 @ 200.125 booked; broker reports 400 @ 200.11 + 600 @ 200.135, no ids.
    let mut b = B::new();
    let out = run(&[
        b.fill(10, S, 400, "200.11", 0),
        b.internal(1, S, 1000, "200.125"),
        b.fill(11, S, 600, "200.135", 0),
    ]);
    let m = matched(&out);
    assert_eq!(m.len(), 1);
    assert_eq!(m[0].0, 1);
    assert_eq!(m[0].2, MatchKind::Split);
    let mut f = m[0].1.clone();
    f.sort();
    assert_eq!(f, vec![10, 11]);
}

#[test]
fn split_fill_must_reconcile_notional_not_just_qty() {
    // Quantities add up but the fills average 200.13, not 200.125.
    let mut b = B::new();
    let out = run(&[
        b.internal(1, S, 1000, "200.125"),
        b.fill(10, S, 400, "200.12", 0),
        b.fill(11, S, 600, "200.137", 0),
    ]);
    assert!(matched(&out).is_empty());
    assert_eq!(breaks(&out), vec![BreakKind::PriceMismatch]);
}

#[test]
fn by_ref_allocation_and_qty_break() {
    let mut b = B::new();
    let ok = run(&[
        b.internal(1, S, 300, "10.5"),
        b.fill(10, S, 100, "10.5", 1),
        b.fill(11, S, 200, "10.5", 1),
    ]);
    assert_eq!(matched(&ok)[0].2, MatchKind::ByRef);

    let mut b = B::new();
    let short = run(&[b.internal(1, S, 300, "10.5"), b.fill(10, S, 100, "10.5", 1)]);
    assert!(matched(&short).is_empty());
    assert_eq!(breaks(&short), vec![BreakKind::QtyMismatch]);
}

#[test]
fn overfill() {
    let mut b = B::new();
    let out = run(&[
        b.internal(1, S, 100, "10"),
        b.fill(10, S, 100, "10", 1),
        b.fill(11, S, 50, "10", 1),
    ]);
    // The first fill completes the order and matches; the extra one is unbooked.
    assert_eq!(matched(&out).len(), 1);
    assert_eq!(breaks(&out), vec![BreakKind::UnbookedFill]);
}

#[test]
fn missing_and_unbooked() {
    let mut b = B::new();
    let out = run(&[
        b.internal(1, S, 100, "10"),
        b.fill(10, 100 * S, 100, "10", 0),
    ]);
    let mut k = breaks(&out);
    k.sort();
    assert_eq!(
        k,
        vec![BreakKind::MissingConfirmation, BreakKind::UnbookedFill]
    );
}

#[test]
fn duplicates_are_idempotent_and_conflicts_flagged() {
    let mut b = B::new();
    let i = b.internal(1, S, 100, "10");
    let f = b.fill(10, S, 100, "10", 0);
    let mut conflict = f.clone();
    conflict.qty = Qty(99);
    let out = run(&[i.clone(), i.clone(), f.clone(), f.clone(), conflict]);
    assert_eq!(matched(&out).len(), 1);
    assert_eq!(breaks(&out), vec![BreakKind::IdConflict]);
}

#[test]
fn out_of_order_arrival() {
    let mut b = B::new();
    let i = b.internal(1, 5 * S, 1000, "200.125");
    let f1 = b.fill(10, 4 * S, 400, "200.11", 0);
    let f2 = b.fill(11, 5 * S, 600, "200.135", 0);
    // Fills arrive before the booking, in reverse order.
    let out = run(&[f2, f1, i]);
    assert_eq!(matched(&out).len(), 1);
    assert!(breaks(&out).is_empty());
}

#[test]
fn correction_after_match_unmatches_and_rematches() {
    let mut b = B::new();
    let i1 = b.internal(1, S, 100, "10");
    let f1 = b.fill(10, S, 100, "10", 0);
    let f2 = b.fill(11, S, 200, "10", 0);
    let mut amend = b.internal(1, S, 200, "10");
    amend.action = Action::Amend;
    amend.version = 2;
    let out = run(&[i1, f1, f2, amend]);
    // 1 matches 10; amend to qty 200 unmatches, then rematches with 11; 10 is left unbooked.
    let m = matched(&out);
    assert_eq!(m.len(), 2);
    assert_eq!(m[1].1, vec![11]);
    assert!(out.iter().any(|o| matches!(
        o,
        Outcome::Unmatched {
            reason: UnmatchReason::InternalAmended,
            ..
        }
    )));
    assert_eq!(breaks(&out), vec![BreakKind::UnbookedFill]);
}

#[test]
fn stale_amend_ignored() {
    let mut b = B::new();
    let mut v3 = b.internal(1, S, 100, "10");
    v3.action = Action::Amend;
    v3.version = 3;
    let mut v2 = b.internal(1, S, 999, "10");
    v2.action = Action::Amend;
    v2.version = 2;
    let f = b.fill(10, S, 100, "10", 0);
    let out = run(&[v3, v2, f]);
    assert_eq!(matched(&out).len(), 1);
}

#[test]
fn cancel_before_new_tombstones() {
    let mut b = B::new();
    let mut cancel = b.internal(1, S, 100, "10");
    cancel.action = Action::Cancel;
    cancel.version = 2;
    let new = b.internal(1, S, 100, "10");
    let out = run(&[cancel, new]);
    assert!(out.is_empty(), "{out:?}");
}

#[test]
fn late_confirmation_reopens_break() {
    let mut b = B::new();
    let i = b.internal(1, S, 100, "10");
    // Advance event time far enough to expire the booking.
    let other = b.internal(2, 10 * S, 5, "1");
    let late = b.fill(10, S, 100, "10", 1);
    let out = run(&[i, other, late]);
    assert!(out.iter().any(|o| matches!(o, Outcome::Reopened { .. })));
    assert!(matched(&out).iter().any(|m| m.0 == 1));
}

#[test]
fn ambiguous_allocation_is_not_guessed() {
    // All fills are present when the booking arrives, and two different 2-fill
    // subsets reconcile it equally well: refuse to pick.
    let mut b = B::new();
    let out = run(&[
        b.fill(10, S, 100, "10", 0),
        b.fill(11, S, 200, "10", 0),
        b.fill(12, S, 100, "10", 0),
        b.fill(13, S, 200, "10", 0),
        b.internal(1, S, 300, "10"),
    ]);
    assert!(matched(&out).is_empty());
    assert!(breaks(&out).contains(&BreakKind::Ambiguous));
}

#[test]
fn venue_checks() {
    let mut b = B::new();
    let i = b.internal(1, S, 100, "10");
    let f = b.ev(Source::Broker, Action::New, 10, 1, S, 100, "10", 1, 500);
    let p_ok = b.ev(Source::Exchange, Action::New, 500, 1, S, 100, "10", 0, 0);
    let f2 = b.ev(Source::Broker, Action::New, 11, 1, S, 100, "10", 0, 501);
    let p_bad = b.ev(Source::Exchange, Action::New, 501, 1, S, 100, "10.01", 0, 0);
    let p_orphan = b.ev(Source::Exchange, Action::New, 502, 1, S, 100, "10", 0, 0);
    let mut e = Engine::new(Config::default());
    let mut out = Vec::new();
    for ev in [i, p_ok, f, f2, p_bad, p_orphan] {
        e.process(&ev, &mut out);
    }
    e.flush(&mut out);
    let k: Vec<BreakKind> = out
        .iter()
        .filter_map(|o| match &o.outcome {
            Outcome::Break { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect();
    assert!(k.contains(&BreakKind::VenueMismatch));
    assert!(k.contains(&BreakKind::MissingBrokerConfirm));
    assert_eq!(e.stats().venue_verified, 1);
}

#[test]
fn late_event_rejected() {
    let mut b = B::new();
    let a = b.internal(1, 1000 * S, 1, "1");
    let old = b.internal(2, S, 1, "1");
    let out = run(&[a, old]);
    assert!(breaks(&out).contains(&BreakKind::LateEvent));
}
