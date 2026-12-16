//! `clearmatch` command line.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use clearmatch_core::digest::{digest_of, Digest};
use clearmatch_core::log::{LogReader, LogWriter};
use clearmatch_core::pipeline::{read_outputs, Durability, Pipeline};
use clearmatch_core::{Config, Engine, Event, Outcome, Output};
use clearmatch_gen::{evaluate, generate, GenConfig, Report};
use hdrhistogram::Histogram;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::time::Instant;

#[derive(Parser)]
#[command(
    name = "clearmatch",
    version,
    about = "Deterministic real-time trade reconciliation"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Args, Clone)]
struct GenArgs {
    /// RNG seed.
    #[arg(long, default_value_t = 42)]
    seed: u64,
    /// Internal parent trades to generate.
    #[arg(long, default_value_t = 100_000)]
    trades: usize,
    /// Generate a clean workload with no injected errors or duplicates.
    #[arg(long)]
    clean: bool,
    /// Distinct symbols (fewer = more records competing within a key).
    #[arg(long)]
    symbols: Option<usize>,
    /// Distinct accounts.
    #[arg(long)]
    accounts: Option<u32>,
    /// Probability the broker echoes our order id (0 = pure economic matching).
    #[arg(long)]
    ref_rate: Option<f64>,
    /// Internal trades per second of event time.
    #[arg(long)]
    rate: Option<f64>,
    /// Engine: free fills considered per split search.
    #[arg(long)]
    max_candidates: Option<usize>,
    /// Engine: open bookings a new fill is offered to.
    #[arg(long)]
    max_tries: Option<usize>,
    /// Engine: DFS node budget per split search.
    #[arg(long)]
    budget: Option<u32>,
}

impl GenArgs {
    fn config(&self) -> GenConfig {
        let mut c = if self.clean {
            GenConfig::clean(self.seed, self.trades)
        } else {
            GenConfig {
                seed: self.seed,
                trades: self.trades,
                ..Default::default()
            }
        };
        if let Some(v) = self.symbols {
            c.symbols = v;
        }
        if let Some(v) = self.accounts {
            c.accounts = v;
        }
        if let Some(v) = self.ref_rate {
            c.ref_rate = v;
        }
        if let Some(v) = self.rate {
            c.rate_per_sec = v;
        }
        c
    }

    fn engine(&self) -> Config {
        let mut c = Config::default();
        if let Some(v) = self.max_candidates {
            c.max_candidates = v;
        }
        if let Some(v) = self.max_tries {
            c.max_internal_tries = v;
        }
        if let Some(v) = self.budget {
            c.search_budget = v;
        }
        c
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate a synthetic event stream into a log file.
    Gen {
        #[command(flatten)]
        g: GenArgs,
        #[arg(long, default_value = "data/events.cmlog")]
        out: PathBuf,
    },
    /// Run the durable pipeline over an event log (resumes after a crash).
    Run {
        #[arg(long, default_value = "data/events.cmlog")]
        input: PathBuf,
        #[arg(long, default_value = "data/pipeline")]
        dir: PathBuf,
        #[arg(long, default_value_t = 1_000)]
        sync_every: u64,
        #[arg(long, default_value_t = 250_000)]
        snapshot_every: u64,
        /// Abort the process (no cleanup) after ingesting this many events. For crash testing.
        #[arg(long)]
        crash_after: Option<u64>,
        /// Print each output as JSON.
        #[arg(long)]
        print: bool,
    },
    /// Print an output log as JSON lines.
    Show {
        #[arg(long, default_value = "data/pipeline/output.cmlog")]
        log: PathBuf,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Only breaks.
        #[arg(long)]
        breaks: bool,
    },
    /// Measure detection accuracy against the generator's ground truth.
    Eval {
        #[command(flatten)]
        g: GenArgs,
    },
    /// In-memory throughput and per-event latency benchmark.
    Bench {
        #[command(flatten)]
        g: GenArgs,
        /// Timed repetitions (best and median are reported).
        #[arg(long, default_value_t = 5)]
        reps: usize,
        /// Also benchmark the durable pipeline (WAL + output log + checkpoints).
        #[arg(long)]
        durable: bool,
        #[arg(long, default_value_t = 1_000)]
        sync_every: u64,
        #[arg(long, default_value_t = 250_000)]
        snapshot_every: u64,
        /// Write results as JSON.
        #[arg(long)]
        json: Option<PathBuf>,
    },
    /// Kill the pipeline at random points with real process aborts, recover, and verify
    /// the output log is byte-identical to an uninterrupted run.
    CrashTest {
        #[command(flatten)]
        g: GenArgs,
        #[arg(long, default_value_t = 10)]
        crashes: usize,
        #[arg(long, default_value = "data/crashtest")]
        dir: PathBuf,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Gen { g, out } => cmd_gen(&g, &out),
        Cmd::Run {
            input,
            dir,
            sync_every,
            snapshot_every,
            crash_after,
            print,
        } => cmd_run(
            &input,
            &dir,
            Durability {
                sync_every,
                snapshot_every,
            },
            crash_after,
            print,
        ),
        Cmd::Show { log, limit, breaks } => cmd_show(&log, limit, breaks),
        Cmd::Eval { g } => cmd_eval(&g),
        Cmd::Bench {
            g,
            reps,
            durable,
            sync_every,
            snapshot_every,
            json,
        } => cmd_bench(
            &g,
            reps,
            durable,
            Durability {
                sync_every,
                snapshot_every,
            },
            json,
        ),
        Cmd::CrashTest { g, crashes, dir } => cmd_crash_test(&g, crashes, &dir),
    }
}

fn cmd_gen(g: &GenArgs, out: &Path) -> Result<()> {
    if let Some(p) = out.parent() {
        std::fs::create_dir_all(p)?;
    }
    let _ = std::fs::remove_file(out);
    let ds = generate(&g.config());
    let mut w = LogWriter::<Event>::open(out)?;
    for e in &ds.events {
        w.append(e)?;
    }
    w.sync()?;
    eprintln!(
        "wrote {} events ({} internal trades) to {}",
        ds.events.len(),
        g.trades,
        out.display()
    );
    Ok(())
}

fn cmd_run(
    input: &Path,
    dir: &Path,
    dur: Durability,
    crash_after: Option<u64>,
    print: bool,
) -> Result<()> {
    let (mut p, rec) = Pipeline::open(dir, Config::default(), dur)?;
    let start_at = rec.snapshot_input_records + rec.replayed_events;
    if start_at > 0 {
        eprintln!(
            "recovered: snapshot@{} + replayed {} events, regenerated {} outputs, skipped {} already-persisted",
            rec.snapshot_input_records, rec.replayed_events, rec.regenerated_outputs, rec.skipped_duplicate_outputs
        );
    }
    let reader =
        LogReader::<Event>::open(input).with_context(|| format!("open {}", input.display()))?;
    let mut n = 0u64;
    let t0 = Instant::now();
    for ev in reader.skip(start_at as usize) {
        p.ingest(&ev?)?;
        n += 1;
        if Some(start_at + n) == crash_after {
            eprintln!("aborting after {} events (simulated crash)", start_at + n);
            std::process::abort();
        }
    }
    p.finish()?;
    let dt = t0.elapsed();
    let s = p.engine().stats().clone();
    eprintln!(
        "ingested {n} events in {:.2?} ({:.0} ev/s); matches={} breaks={} unmatches={} reopened={} duplicates={}",
        dt,
        n as f64 / dt.as_secs_f64(),
        s.matches,
        s.breaks,
        s.unmatches,
        s.reopened,
        s.duplicates
    );
    let outs = read_outputs(&dir.join("output.cmlog"))?;
    eprintln!(
        "output log: {} records, digest {}",
        outs.len(),
        digest_of(&outs)
    );
    if print {
        for o in outs {
            println!("{}", serde_json::to_string(&o)?);
        }
    }
    Ok(())
}

fn cmd_show(log: &Path, limit: usize, breaks: bool) -> Result<()> {
    let mut shown = 0;
    for o in LogReader::<Output>::open(log)? {
        let o = o?;
        if breaks && !matches!(o.outcome, Outcome::Break { .. }) {
            continue;
        }
        println!("{}", serde_json::to_string(&o)?);
        shown += 1;
        if shown >= limit {
            break;
        }
    }
    Ok(())
}

fn run_engine(cfg: &Config, events: &[Event]) -> (Vec<Output>, Engine) {
    let mut e = Engine::new(cfg.clone());
    let mut out = Vec::with_capacity(events.len());
    for ev in events {
        e.process(ev, &mut out);
    }
    e.flush(&mut out);
    (out, e)
}

fn print_report(r: &Report) {
    println!("internal trades evaluated : {}", r.internals);
    println!(
        "  expected to match       : {}",
        r.true_matches + r.false_breaks
    );
    println!("    matched               : {}", r.true_matches);
    println!("    false breaks          : {}", r.false_breaks);
    println!("  expected breaks         : {}", r.expected_breaks);
    println!(
        "    detected              : {} (recall {:.4})",
        r.detected_breaks,
        r.break_recall()
    );
    println!("    right break kind      : {}", r.correctly_classified);
    println!("    FALSE MATCHES         : {}", r.false_matches);
    println!("  undecided               : {}", r.undecided);
    println!("  ambiguous (escalated)   : {}", r.ambiguous);
    println!("break precision           : {:.4}", r.break_precision());
    println!(
        "cancelled bookings        : {} ok, {} wrong",
        r.cancelled_ok, r.cancelled_wrong
    );
    println!(
        "unbooked fills            : {}/{} detected",
        r.unbooked_detected, r.unbooked_expected
    );
    println!(
        "venue issues              : {}/{} detected, {} false",
        r.venue_detected, r.venue_expected, r.venue_false
    );
    println!("matches by kind           : {:?}", r.matched_by_kind);
    println!("breaks by kind            : {:?}", r.breaks_by_kind);
    println!("injected -> verdict       :");
    for (k, v) in &r.confusion {
        println!("    {k:<45} {v}");
    }
}

fn cmd_eval(g: &GenArgs) -> Result<()> {
    let ds = generate(&g.config());
    let (out, e) = run_engine(&g.engine(), &ds.events);
    println!(
        "events: {}  outputs: {}  duplicates dropped: {}",
        ds.events.len(),
        out.len(),
        e.stats().duplicates
    );
    print_report(&evaluate(&ds.truth, &out));
    Ok(())
}

#[derive(Serialize)]
struct BenchResult {
    events: usize,
    trades: usize,
    seed: u64,
    clean: bool,
    reps: usize,
    throughput_best_eps: f64,
    throughput_median_eps: f64,
    latency_ns: Percentiles,
    durable: Option<DurableResult>,
    output_digest: String,
    machine: String,
}

#[derive(Serialize)]
struct Percentiles {
    p50: u64,
    p90: u64,
    p99: u64,
    p999: u64,
    max: u64,
    mean: f64,
}

#[derive(Serialize)]
struct DurableResult {
    sync_every: u64,
    snapshot_every: u64,
    throughput_eps: f64,
    snapshot_bytes: u64,
}

fn machine() -> String {
    let cpu = std::fs::read_to_string("/proc/cpuinfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("model name"))
                .map(|l| l.split(':').nth(1).unwrap_or("").trim().to_string())
        })
        .unwrap_or_else(|| "unknown".into());
    format!(
        "{cpu}; {} logical cores; {}",
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0),
        std::env::consts::OS
    )
}

fn cmd_bench(
    g: &GenArgs,
    reps: usize,
    durable: bool,
    dur: Durability,
    json: Option<PathBuf>,
) -> Result<()> {
    let ds = generate(&g.config());
    let n = ds.events.len();
    eprintln!("generated {n} events from {} trades", g.trades);

    // Warm-up + digest.
    let ecfg = g.engine();
    let (out, _) = run_engine(&ecfg, &ds.events);
    let digest = digest_of(&out);

    // Throughput: no per-event timing overhead.
    let mut tps = Vec::new();
    for _ in 0..reps {
        let mut e = Engine::new(ecfg.clone());
        let mut buf = Vec::with_capacity(64);
        let mut d = Digest::default();
        let t0 = Instant::now();
        for ev in &ds.events {
            e.process(ev, &mut buf);
            buf.clear();
        }
        e.flush(&mut buf);
        let dt = t0.elapsed().as_secs_f64();
        d.extend(&buf);
        tps.push(n as f64 / dt);
    }
    tps.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let best = *tps.last().unwrap();
    let median = tps[tps.len() / 2];

    // Latency: time each process() call (includes any timer expiries it triggers).
    let mut h = Histogram::<u64>::new_with_bounds(1, 10_000_000_000, 3)?;
    let mut e = Engine::new(ecfg.clone());
    let mut buf = Vec::with_capacity(64);
    for ev in &ds.events {
        let t0 = Instant::now();
        e.process(ev, &mut buf);
        let ns = t0.elapsed().as_nanos() as u64;
        h.record(ns.max(1))?;
        buf.clear();
    }
    eprintln!(
        "engine stats: {:?}; live records at end: {}",
        e.stats(),
        e.live_records()
    );
    let lat = Percentiles {
        p50: h.value_at_quantile(0.50),
        p90: h.value_at_quantile(0.90),
        p99: h.value_at_quantile(0.99),
        p999: h.value_at_quantile(0.999),
        max: h.max(),
        mean: h.mean(),
    };

    let durable_res = if durable {
        let dir = std::env::temp_dir().join(format!("clearmatch-bench-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (mut p, _) = Pipeline::open(&dir, ecfg.clone(), dur)?;
        let t0 = Instant::now();
        for ev in &ds.events {
            p.ingest(ev)?;
        }
        p.finish()?;
        let dt = t0.elapsed().as_secs_f64();
        let snap = std::fs::metadata(dir.join("engine.snap"))
            .map(|m| m.len())
            .unwrap_or(0);
        let outs = read_outputs(&dir.join("output.cmlog"))?;
        anyhow::ensure!(
            digest_of(&outs) == digest,
            "durable pipeline output differs from in-memory run"
        );
        let _ = std::fs::remove_dir_all(&dir);
        Some(DurableResult {
            sync_every: dur.sync_every,
            snapshot_every: dur.snapshot_every,
            throughput_eps: n as f64 / dt,
            snapshot_bytes: snap,
        })
    } else {
        None
    };

    let r = BenchResult {
        events: n,
        trades: g.trades,
        seed: g.seed,
        clean: g.clean,
        reps,
        throughput_best_eps: best,
        throughput_median_eps: median,
        latency_ns: lat,
        durable: durable_res,
        output_digest: digest,
        machine: machine(),
    };
    println!("events           : {}", r.events);
    println!(
        "throughput       : {:.0} ev/s best, {:.0} ev/s median ({} reps)",
        best, median, reps
    );
    println!(
        "latency/event    : p50 {} ns, p90 {} ns, p99 {} ns, p99.9 {} ns, max {} ns, mean {:.0} ns",
        r.latency_ns.p50,
        r.latency_ns.p90,
        r.latency_ns.p99,
        r.latency_ns.p999,
        r.latency_ns.max,
        r.latency_ns.mean
    );
    if let Some(d) = &r.durable {
        println!(
            "durable pipeline : {:.0} ev/s (fsync every {} events, snapshot every {}, last snapshot {} KiB)",
            d.throughput_eps,
            d.sync_every,
            d.snapshot_every,
            d.snapshot_bytes / 1024
        );
    }
    println!("output digest    : {}", r.output_digest);
    println!("machine          : {}", r.machine);
    if let Some(p) = json {
        std::fs::write(p, serde_json::to_string_pretty(&r)?)?;
    }
    Ok(())
}

fn cmd_crash_test(g: &GenArgs, crashes: usize, dir: &Path) -> Result<()> {
    let exe = std::env::current_exe()?;
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir)?;
    let input = dir.join("events.cmlog");
    cmd_gen(g, &input)?;
    let total = LogReader::<Event>::open(&input)?.count() as u64;

    let run = |pdir: &PathBuf, crash_after: Option<u64>| -> Result<std::process::ExitStatus> {
        let mut c = std::process::Command::new(&exe);
        c.args([
            "run",
            "--sync-every",
            "500",
            "--snapshot-every",
            "20000",
            "--input",
        ])
        .arg(&input)
        .arg("--dir")
        .arg(pdir);
        if let Some(n) = crash_after {
            c.arg("--crash-after").arg(n.to_string());
        }
        c.stderr(std::process::Stdio::null());
        Ok(c.status()?)
    };

    let ref_dir = dir.join("reference");
    anyhow::ensure!(run(&ref_dir, None)?.success(), "reference run failed");
    let reference = read_outputs(&ref_dir.join("output.cmlog"))?;

    let crash_dir = dir.join("crashy");
    let mut points: Vec<u64> = (1..=crashes as u64)
        .map(|i| i * total / (crashes as u64 + 1) + (i * 7919) % 1000)
        .collect();
    points.sort();
    for p in &points {
        let st = run(&crash_dir, Some(*p))?;
        eprintln!(
            "killed at event {p}: exit {:?}",
            st.code().map_or("signal".to_string(), |c| c.to_string())
        );
    }
    anyhow::ensure!(
        run(&crash_dir, None)?.success(),
        "final recovery run failed"
    );
    let recovered = read_outputs(&crash_dir.join("output.cmlog"))?;
    let (a, b) = (digest_of(&reference), digest_of(&recovered));
    println!("events             : {total}");
    println!("process aborts     : {}", points.len());
    println!("reference outputs  : {} digest {a}", reference.len());
    println!("recovered outputs  : {} digest {b}", recovered.len());
    anyhow::ensure!(a == b, "MISMATCH: recovered output differs from reference");
    println!("OK: identical output log, no duplicated or lost outcomes");
    Ok(())
}
