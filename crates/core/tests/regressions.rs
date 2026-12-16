//! Regression tests for bugs found in code review. Each test names the failure it pins.

use clearmatch_core::pipeline::{read_outputs, Durability, Pipeline};
use clearmatch_core::*;

const S: Nanos = 1_000_000_000;

struct G(u64);
impl G {
    #[allow(clippy::too_many_arguments)]
    fn ev(
        &mut self,
        source: Source,
        action: Action,
        id: u64,
        version: u32,
        t: Nanos,
        qty: i64,
        oref: u64,
        vref: u64,
        sym: &str,
    ) -> Event {
        self.0 += 1;
        Event {
            source,
            event_id: self.0,
            action,
            id,
            version,
            event_time: t,
            symbol: Symbol::new(sym),
            account: 7,
            side: Side::Buy,
            qty: Qty(qty),
            price: "10".parse().unwrap(),
            order_ref: oref,
            venue_ref: vref,
        }
    }
}

fn run(evs: &[Event]) -> (Vec<Outcome>, Engine) {
    let mut e = Engine::new(Config::default());
    let mut out = vec![];
    for x in evs {
        e.process(x, &mut out);
    }
    (out.into_iter().map(|o| o.outcome).collect(), e)
}

fn kinds(out: &[Outcome]) -> Vec<BreakKind> {
    out.iter()
        .filter_map(|o| match o {
            Outcome::Break { kind, .. } => Some(*kind),
            _ => None,
        })
        .collect()
}

#[test]
fn late_print_amend_does_not_panic_after_gc() {
    // A print amended near its GC time used to be deleted by a stale GC timer while
    // its linked fill's venue check was still pending, then indexed -> panic.
    let mut g = G(0);
    let (out, _) = run(&[
        g.ev(Source::Exchange, Action::New, 500, 1, 0, 100, 0, 0, "AAPL"),
        g.ev(
            Source::Broker,
            Action::New,
            50,
            1,
            2 * S,
            100,
            0,
            500,
            "AAPL",
        ),
        g.ev(
            Source::Internal,
            Action::New,
            1,
            1,
            2 * S,
            100,
            0,
            0,
            "AAPL",
        ),
        g.ev(
            Source::Internal,
            Action::New,
            99,
            1,
            10 * S + S / 2,
            1,
            0,
            0,
            "ZZZ",
        ),
        g.ev(
            Source::Exchange,
            Action::Amend,
            500,
            2,
            9 * S,
            100,
            0,
            0,
            "AAPL",
        ),
        g.ev(Source::Internal, Action::New, 98, 1, 14 * S, 1, 0, 0, "ZZZ"),
    ]);
    assert!(!kinds(&out).contains(&BreakKind::VenueMismatch));
}

#[test]
fn broken_groups_are_garbage_collected() {
    // Fills inside internal-side breaks, and venue break entries, used to leak forever.
    let mut g = G(0);
    let (_, e) = run(&[
        g.ev(Source::Internal, Action::New, 1, 1, 0, 100, 0, 0, "AAPL"),
        g.ev(Source::Broker, Action::New, 50, 1, 0, 60, 1, 0, "AAPL"),
        g.ev(
            Source::Internal,
            Action::New,
            99,
            1,
            100 * S,
            1,
            0,
            0,
            "ZZZ",
        ),
        g.ev(
            Source::Internal,
            Action::New,
            98,
            1,
            200 * S,
            1,
            0,
            0,
            "ZZZ",
        ),
    ]);
    // Only the latest marker booking (98) and possibly 99's leftovers may remain.
    assert!(e.live_records() <= 1, "live records: {}", e.live_records());
}

#[test]
fn print_unlinked_after_its_deadline_still_breaks() {
    // Cancelling the only fill for a print after the print's deadline passed used to
    // leave the print Open with no timer: the missing confirmation was never reported.
    let mut g = G(0);
    let (out, _) = run(&[
        g.ev(Source::Exchange, Action::New, 500, 1, 0, 100, 0, 0, "AAPL"),
        g.ev(Source::Broker, Action::New, 50, 1, 0, 100, 0, 500, "AAPL"),
        g.ev(Source::Internal, Action::New, 99, 1, 5 * S, 1, 0, 0, "ZZZ"),
        g.ev(
            Source::Broker,
            Action::Cancel,
            50,
            2,
            4 * S,
            100,
            0,
            500,
            "AAPL",
        ),
        g.ev(Source::Internal, Action::New, 98, 1, 30 * S, 1, 0, 0, "ZZZ"),
    ]);
    assert!(
        kinds(&out).contains(&BreakKind::MissingBrokerConfirm),
        "{out:?}"
    );
}

#[test]
fn ambiguity_resolved_by_cancel_is_retried() {
    let mut g = G(0);
    let (out, _) = run(&[
        g.ev(Source::Broker, Action::New, 50, 1, S, 100, 0, 0, "AAPL"),
        g.ev(Source::Broker, Action::New, 51, 1, S, 100, 0, 0, "AAPL"),
        g.ev(Source::Internal, Action::New, 1, 1, S, 100, 0, 0, "AAPL"),
        g.ev(Source::Broker, Action::Cancel, 51, 2, S, 100, 0, 0, "AAPL"),
    ]);
    assert!(
        out.iter()
            .any(|o| matches!(o, Outcome::Matched { internal: 1, .. })),
        "{out:?}"
    );
}

#[test]
fn late_fill_resolves_missing_broker_confirm() {
    let mut g = G(0);
    let mut e = Engine::new(Config::default());
    let mut out = vec![];
    for x in [
        g.ev(Source::Exchange, Action::New, 500, 1, 0, 100, 0, 0, "AAPL"),
        g.ev(Source::Internal, Action::New, 99, 1, 4 * S, 1, 0, 0, "ZZZ"),
        g.ev(Source::Broker, Action::New, 50, 1, 0, 100, 0, 500, "AAPL"),
    ] {
        e.process(&x, &mut out);
    }
    e.flush(&mut out);
    let o: Vec<Outcome> = out.into_iter().map(|o| o.outcome).collect();
    assert!(
        o.iter().any(|x| matches!(x, Outcome::Reopened { .. })),
        "{o:?}"
    );
    assert_eq!(e.stats().venue_verified, 1);
}

#[test]
fn output_log_ahead_of_input_wal_is_truncated_on_recovery() {
    // If the output log reached disk but the input event that produced it did not,
    // recovery used to keep the stale output and skip the regenerated one.
    let mut g = G(0);
    let dir = std::env::temp_dir().join(format!("clearmatch-reg-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let d = Durability {
        sync_every: 1000,
        snapshot_every: 1000,
    };
    let (mut p, _) = Pipeline::open(&dir, Config::default(), d).unwrap();
    p.ingest(&g.ev(Source::Internal, Action::New, 1, 1, 0, 100, 0, 0, "AAPL"))
        .unwrap();
    p.ingest(&g.ev(Source::Broker, Action::New, 50, 1, 0, 100, 0, 0, "AAPL"))
        .unwrap();
    p.crash().unwrap();
    let inp = dir.join("input.cmlog");
    let bytes = std::fs::read(&inp).unwrap();
    let first = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize + 8;
    std::fs::write(&inp, &bytes[..first]).unwrap();

    let (mut p, _) = Pipeline::open(&dir, Config::default(), d).unwrap();
    p.ingest(&g.ev(Source::Broker, Action::New, 51, 1, 0, 100, 0, 0, "AAPL"))
        .unwrap();
    p.finish().unwrap();
    let outs = read_outputs(&dir.join("output.cmlog")).unwrap();
    let matched: Vec<_> = outs
        .iter()
        .filter_map(|o| match &o.outcome {
            Outcome::Matched { fills, .. } => Some(fills.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(matched, vec![vec![51]]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn redelivered_old_duplicate_is_not_a_late_event() {
    let mut g = G(0);
    let a = g.ev(Source::Internal, Action::New, 1, 1, S, 1, 0, 0, "AAPL");
    let far = g.ev(
        Source::Internal,
        Action::New,
        2,
        1,
        S + 10 * S + S / 2,
        1,
        0,
        0,
        "ZZZ",
    );
    let (out, e) = run(&[a.clone(), far, a]);
    assert!(!kinds(&out).contains(&BreakKind::LateEvent), "{out:?}");
    assert_eq!(e.stats().duplicates, 1);
}
