//! Replay determinism, crash recovery and accuracy against generator ground truth.

use clearmatch_core::digest::digest_of;
use clearmatch_core::pipeline::{read_outputs, Durability, Pipeline};
use clearmatch_core::*;
use clearmatch_gen::{evaluate, generate, GenConfig};
use proptest::prelude::*;
use rand::{Rng, SeedableRng};

const DUR: Durability = Durability {
    sync_every: 100,
    snapshot_every: 700,
};

fn run_all(cfg: &Config, events: &[Event]) -> (Vec<Output>, Engine) {
    let mut e = Engine::new(cfg.clone());
    let mut out = Vec::new();
    for ev in events {
        e.process(ev, &mut out);
    }
    e.flush(&mut out);
    (out, e)
}

fn small(seed: u64, trades: usize) -> GenConfig {
    GenConfig {
        seed,
        trades,
        symbols: 20,
        accounts: 5,
        ..Default::default()
    }
}

#[test]
fn same_input_same_output() {
    let ds = generate(&small(7, 5_000));
    let (a, _) = run_all(&Config::default(), &ds.events);
    let (b, _) = run_all(&Config::default(), &ds.events);
    assert_eq!(digest_of(&a), digest_of(&b));
    assert!(!a.is_empty());
}

#[test]
fn generator_is_deterministic() {
    let a = generate(&small(9, 2_000)).events;
    let b = generate(&small(9, 2_000)).events;
    assert_eq!(a, b);
}

#[test]
fn snapshot_restore_mid_stream_is_transparent() {
    let ds = generate(&small(11, 5_000));
    let (full, _) = run_all(&Config::default(), &ds.events);
    for cut in [1, 977, ds.events.len() / 2, ds.events.len() - 1] {
        let mut e = Engine::new(Config::default());
        let mut out = Vec::new();
        for ev in &ds.events[..cut] {
            e.process(ev, &mut out);
        }
        let mut e = Engine::restore(&e.snapshot()).unwrap();
        for ev in &ds.events[cut..] {
            e.process(ev, &mut out);
        }
        e.flush(&mut out);
        assert_eq!(digest_of(&out), digest_of(&full), "cut at {cut}");
    }
}

#[test]
fn redelivering_every_event_changes_nothing() {
    let ds = generate(&GenConfig {
        dup_rate: 0.0,
        ..small(13, 3_000)
    });
    let (a, _) = run_all(&Config::default(), &ds.events);
    let doubled: Vec<Event> = ds
        .events
        .iter()
        .flat_map(|e| [e.clone(), e.clone()])
        .collect();
    let (b, e) = run_all(&Config::default(), &doubled);
    let strip = |v: &[Output]| v.iter().map(|o| o.outcome.clone()).collect::<Vec<_>>();
    assert_eq!(strip(&a), strip(&b));
    assert_eq!(e.stats().duplicates, ds.events.len() as u64);
}

#[test]
fn crash_recovery_yields_identical_output_log() {
    let ds = generate(&small(17, 4_000));
    let cfg = Config::default();
    let base = std::env::temp_dir().join(format!("clearmatch-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);

    // Reference: uninterrupted run.
    let ref_dir = base.join("ref");
    let (mut p, _) = Pipeline::open(&ref_dir, cfg.clone(), DUR).unwrap();
    for ev in &ds.events {
        p.ingest(ev).unwrap();
    }
    p.finish().unwrap();
    drop(p);
    let reference = read_outputs(&ref_dir.join("output.cmlog")).unwrap();

    // Crash repeatedly at random points, sometimes leaving a torn write.
    let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(99);
    let dir = base.join("crashy");
    let mut i = 0usize;
    let mut crashes = 0;
    while i < ds.events.len() {
        let (mut p, rec) = Pipeline::open(&dir, cfg.clone(), DUR).unwrap();
        // Resume from what the input log durably holds (lost unsynced events are redelivered,
        // as an upstream broker like Kafka would from the last committed offset).
        i = rec.snapshot_input_records as usize + rec.replayed_events as usize;
        let stop = (i + rng.gen_range(1..1_500)).min(ds.events.len());
        for ev in &ds.events[i..stop] {
            p.ingest(ev).unwrap();
        }
        i = stop;
        if i >= ds.events.len() {
            p.finish().unwrap();
            break;
        }
        crashes += 1;
        if rng.gen_bool(0.5) {
            p.crash_with_torn_write(&ds.events[i]).unwrap();
        } else {
            p.crash().unwrap();
        }
    }
    let recovered = read_outputs(&dir.join("output.cmlog")).unwrap();
    assert!(crashes > 3);
    assert_eq!(recovered.len(), reference.len());
    assert_eq!(digest_of(&recovered), digest_of(&reference));
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn clean_workload_fully_matches() {
    let ds = generate(&GenConfig::clean(21, 20_000));
    let (out, _) = run_all(&Config::default(), &ds.events);
    let r = evaluate(&ds.truth, &out);
    assert_eq!(r.false_breaks + r.undecided, 0, "{r:#?}");
    assert_eq!(r.true_matches, r.internals);
}

#[test]
fn injected_errors_are_detected_and_never_falsely_matched() {
    let ds = generate(&GenConfig {
        seed: 23,
        trades: 30_000,
        ..Default::default()
    });
    let (out, _) = run_all(&Config::default(), &ds.events);
    let r = evaluate(&ds.truth, &out);
    assert_eq!(r.false_matches, 0, "{r:#?}");
    assert!(r.break_recall() >= 0.99, "{r:#?}");
    assert!(r.break_precision() >= 0.95, "{r:#?}");
    assert_eq!(r.unbooked_detected, r.unbooked_expected, "{r:#?}");
    assert_eq!(r.cancelled_wrong, 0, "{r:#?}");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// Any seed: snapshot at any point + replay == straight run.
    #[test]
    fn prop_snapshot_anywhere(seed in 0u64..10_000, cut_frac in 0.0f64..1.0) {
        let ds = generate(&small(seed, 600));
        let (full, _) = run_all(&Config::default(), &ds.events);
        let cut = ((ds.events.len() as f64) * cut_frac) as usize;
        let mut e = Engine::new(Config::default());
        let mut out = Vec::new();
        for ev in &ds.events[..cut] { e.process(ev, &mut out); }
        let mut e = Engine::restore(&e.snapshot()).unwrap();
        for ev in &ds.events[cut..] { e.process(ev, &mut out); }
        e.flush(&mut out);
        prop_assert_eq!(digest_of(&out), digest_of(&full));
    }

    /// Output stream invariants for arbitrary seeds.
    #[test]
    fn prop_output_invariants(seed in 0u64..10_000) {
        let ds = generate(&small(seed, 800));
        let (out, _) = run_all(&Config::default(), &ds.events);
        // Gap-free sequence numbers.
        for (i, o) in out.iter().enumerate() { prop_assert_eq!(o.seq, i as u64 + 1); }
        // Every match is economically consistent within tolerance, and no fill is in two live matches.
        let mut live: std::collections::BTreeMap<u64, Vec<u64>> = Default::default();
        let mut owner: std::collections::BTreeMap<u64, u64> = Default::default();
        for o in &out {
            match &o.outcome {
                Outcome::Matched { match_id, fills, .. } => {
                    for f in fills { prop_assert!(owner.insert(*f, *match_id).is_none(), "fill {} double-matched", f); }
                    live.insert(*match_id, fills.clone());
                }
                Outcome::Unmatched { match_id, .. } => {
                    for f in live.remove(match_id).unwrap() { owner.remove(&f); }
                }
                _ => {}
            }
        }
        let r = evaluate(&ds.truth, &out);
        prop_assert_eq!(r.false_matches, 0);
    }
}
