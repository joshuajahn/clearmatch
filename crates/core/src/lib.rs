//! ClearMatch core: a deterministic, event-time trade reconciliation engine.
//!
//! See the repository README for the architecture and design rationale.

pub mod digest;
pub mod engine;
pub mod event;
pub mod log;
pub mod money;
pub mod outcome;
pub mod pipeline;

pub use engine::{Config, Engine, Stats};
pub use event::{Action, Event, Key, Nanos, Side, Source, Symbol};
pub use money::{Notional, Price, Qty};
pub use outcome::{BreakKind, MatchKind, Outcome, Output, UnmatchReason};
