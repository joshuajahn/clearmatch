# ClearMatch

**A deterministic, real-time trade reconciliation engine in Rust.**

ClearMatch consumes three out-of-order event streams (internal bookings, broker
confirmations, exchange drop copy) and continuously decides which records describe
the same economic trade, including one booking that the broker confirmed as several
partial fills. Anything that doesn't reconcile becomes a typed *break*. Corrections,
cancels, duplicates and late data are handled as first-class events. The engine is
replayable bit-for-bit, and it recovers from crashes without losing or duplicating
a single match.

```
booked:  AAPL  BUY  1,000 @ 200.125
broker:  AAPL  BUY    400 @ 200.11      (no order id)
broker:  AAPL  BUY    600 @ 200.135     (no order id)
         ──────────────────────────
         400×200.11 + 600×200.135 = 200,125.00 = 1,000×200.125   →  Matched (Split)
```

## Results

Measured with `bench/run.sh` on a 4-vCPU cloud VM (Intel Xeon @ 2.10GHz). The
engine runs single-threaded. The workload is 200,000 synthetic parent trades:
1.43M events, ~2.9 fills per parent, 2% duplicate deliveries, out-of-order arrival
and injected errors.

| Metric | Result |
|---|---|
| Engine throughput (in-memory) | **~550,000 events/s** (median of 5: 531k) |
| Per-event latency | **p50 0.98 µs · p99 23 µs · p99.9 101 µs** |
| Durable pipeline (WAL + output log, fsync every 1k events, snapshot every 250k) | **~230,000 events/s** |
| Crash recovery (8 real `abort()`s mid-stream, 358k events) | Output log **byte-identical** to an uninterrupted run |
| False matches (5 seeds × 100k trades, 12.5k injected breaks) | **0** |
| Break recall / precision | **100% / 100%** (5 of 5 seeds) |
| Break classified with the right type | 95.5% (the rest are typed `MissingConfirmation`; see below) |

These numbers meet the original stretch targets of ≥100k events/s and p99 < 10 ms
by a wide margin. Latency is the wall time of one `Engine::process` call, including
any timer expiries that call triggers. The max outlier (~18 ms) comes from hash-table
growth, not from matching.

### Where economic matching breaks down

When brokers don't echo our order id, matching must be purely economic: find a set of
fills in the same *key* (symbol, account, side) and time window whose quantities sum
exactly to the booking and whose notional agrees within rounding. That is constrained
subset-sum. The density sweep below runs 30k trades with **no** order references
while shrinking the number of keys, so more open records compete in each one:

| keys (symbol × account × side) | match rate | false matches | throughput |
|---:|---:|---:|---:|
| 20,000 | 100.0% | 0 | 577k ev/s |
| 5,000 | 100.0% | 0 | 519k ev/s |
| 1,000 | 93.7% | 0 | 155k ev/s |
| 200 | 15.7% | 0 | 51k ev/s |
| 20 | 2.2% | 0 | 49k ev/s |

The engine **degrades safely**. It never invents a match: unresolved records become
breaks for a human to review. Search work per event is bounded by a DFS node budget,
so throughput falls but latency stays bounded. Widening the search
(`--max-candidates 32 --max-tries 32`) raises the 200-key match rate to ~55%, but it
starts producing false matches and costs 10× in throughput. The default favors
safety. A smarter dense-book algorithm is the most interesting open problem here
(see Roadmap).

## Architecture

```mermaid
flowchart LR
    A[Internal bookings] --> W
    B[Broker confirmations] --> W
    C[Exchange drop copy] --> W
    W[(Input WAL<br/>checksummed, append-only)] --> E
    subgraph E[Matching engine · single-threaded · event time]
      D[Dedupe by event id] --> V[Versioning<br/>amend / cancel]
      V --> M[Exact · by-reference · split-fill search]
      M --> T[Deadline timers<br/>watermark]
      T --> K[Break classification]
    end
    E --> O[(Output log<br/>gap-free seq)]
    E -. periodic .-> S[(Snapshot)]
    O --> X[Ops tools / dashboard]
```

```
crates/
  core/   engine, fixed-point money, checksummed log, durable pipeline   (no I/O in the engine)
  gen/    seeded workload generator with labeled injected errors + evaluator
  cli/    `clearmatch` binary: gen · run · show · eval · bench · crash-test
```

## Design decisions

**Fixed-point arithmetic everywhere.** Prices are `i64` micro-units (10⁻⁶) and
notionals are `i128`. Decimal strings are parsed exactly. A float never touches
money.

**Event time, not wall time.** Every decision is a function of the input sequence
alone. A *watermark* trails the highest event time seen by `allowed_lateness`. Each
record gets a deadline of `max(event_time, watermark) + match_window`.

**Eager matches, lazy breaks.** A match is declared the moment a consistent
allocation exists. A break is declared only when the watermark passes the record's
deadline, which gives late and corrected data a chance to arrive first. This
asymmetry is why the engine sees almost no false breaks despite heavy disorder.

**Three ways to match:**

1. *By reference:* the broker echoed our order id. The engine allocates referenced
   fills only, and never "tops up" with unreferenced fills. A bug found by the clean
   200k-trade workload showed that an identical-looking fill from another order would
   get stolen.
2. *Exact:* one fill with the same key, quantity and notional.
3. *Split:* the constrained subset search. Candidates are the nearest-in-time free
   fills in the key and window. The search runs by increasing set size, so the
   smallest allocation wins, and a node budget caps the work. When a new fill
   arrives, only allocations that *include it* are searched, because every other
   allocation was already tried. **If two allocations of the same size reconcile, the
   engine refuses to guess** and escalates the booking as `Ambiguous`.

**Corrections undo decisions.** Amending or cancelling a matched record emits
`Unmatched` and re-runs matching for every member. The same applies to a record that
is part of a break: the break gets `Reopened`. A late confirmation can resolve a
declared `MissingConfirmation` or `MissingBrokerConfirm`. Stale versions are ignored.
A cancel that arrives before its `New` leaves a tombstone.

**Idempotency.** Events are deduplicated by `(source, event_id)` with a payload
fingerprint. An exact redelivery is dropped. The same id with a different payload is
an `IdConflict` break. The dedupe table expires incrementally, in event-time buckets.
Events older than `watermark - retention` are rejected as `LateEvent`, because the
records they would amend may already be gone.

**Determinism contract.** Any collection whose iteration order can influence a
decision is a `BTreeMap`/`BTreeSet`. Hash maps (unseeded FxHash) are used only for
point lookups and are never iterated. Ties break on explicit keys: time distance,
then id. Tests check this three ways:
- replaying the same input gives the same BLAKE3 output digest;
- snapshot/restore at an arbitrary point is transparent (property-tested);
- redelivering *every* event changes nothing.

**Break taxonomy.** `QtyMismatch` · `Overfill` · `PriceMismatch` ·
`MissingConfirmation` · `UnbookedFill` · `Ambiguous` · `UnverifiedFill` (no exchange
print) · `VenueMismatch` · `MissingBrokerConfirm` (print with no broker fill) ·
`LateEvent` · `IdConflict`. Near-match diagnostics explain unreferenced breaks, for
example a same-quantity fill at the wrong price, or fills that fall short of the
booking. The diagnostics skip any fill that another open booking could still claim,
so a diagnosis never steals evidence from a trade that might still match. That is the
source of the 4.5% "generic `MissingConfirmation`" classifications.

## Durability and crash recovery

`Pipeline` wraps the engine with:
- an **input WAL**: frames of `[len][crc32][bincode]`;
- an **output log**: every outcome carries a gap-free `seq` and the `input_seq` that
  produced it;
- a periodic **snapshot**, written atomically via temp file, fsync and rename.

Recovery works in four steps:
1. Load the snapshot.
2. Truncate any torn WAL tail.
3. Truncate outputs whose input event didn't survive. The two logs flush
   independently, so the output log can get ahead of the WAL.
4. Deterministically replay the WAL from the snapshot's byte offset, skipping outputs
   whose `seq` is already persisted.

Events after the last group commit are re-sent by upstream (Kafka-style at-least-once
delivery) and absorbed by deduplication. The result is effectively-once output.

`clearmatch crash-test` checks this with real process aborts. It kills
`clearmatch run` 8 times at different points, recovers each time, and compares the
final output log's digest against an uninterrupted run. A property-style test in
`tests/determinism.rs` adds random crashes with torn writes.

## Correctness work

The suite has 34 tests:
- 15 hand-written scenarios, one per behaviour;
- 7 regression tests;
- determinism and crash-recovery tests;
- property tests over random seeds. They assert gap-free sequence numbers, that no
  fill sits in two live matches, and zero false matches.

`clearmatch eval` scores the engine against the generator's ground-truth labels.

A separate review pass looking specifically for state-machine bugs found several real
ones, each now pinned by a test in `tests/regressions.rs`:
- a print could be garbage-collected before its fill's venue check, causing a panic
  that would recur on every replay (a poison pill);
- the output log could get ahead of the WAL after power loss;
- fills inside breaks were never collected;
- a print unlinked after its deadline was never reported;
- ambiguous bookings were never retried.

## Running it

```bash
cargo test --release                        # full suite
cargo run --release -- eval --trades 100000 # accuracy vs. ground truth
cargo run --release -- bench --trades 200000 --durable
cargo run --release -- crash-test --trades 50000 --crashes 8
bench/run.sh                                # reproduce every number above

# end-to-end with files
cargo run --release -- gen --trades 100000 --out data/events.cmlog
cargo run --release -- run --input data/events.cmlog --dir data/pipeline
cargo run --release -- show --log data/pipeline/output.cmlog --breaks --limit 20
```

The workload is tunable: `--symbols`, `--accounts`, `--ref-rate`, `--rate` and
`--clean`. So is the engine: `--max-candidates`, `--max-tries` and `--budget`.

## Roadmap

- **Dense-book matching.** Meet-in-the-middle over (qty, notional) pairs, or an ILP
  fallback for small ambiguous clusters, to lift the 200-key match rate without false
  matches.
- **Streaming ingress** from Redpanda/Kafka with offset commits tied to the group
  commit.
- **PostgreSQL audit sink** for the output log, plus an operations dashboard for
  open breaks.
- **AI investigation assistant.** An LLM that *explains* breaks to an operator using
  the break record and nearby events. It stays strictly outside the matching path;
  matching stays deterministic.
- **Sharding by key** across cores. Keys are independent, so each shard is its own
  deterministic engine.

## Data

All data is synthetic, produced by a seeded ChaCha RNG (`crates/gen`). No real
trading data is used.

## License

MIT
