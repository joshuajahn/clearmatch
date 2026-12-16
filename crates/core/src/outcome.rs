//! Engine outputs.

use crate::event::{Key, Source};
use serde::{Deserialize, Serialize};

/// How a match was established.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum MatchKind {
    /// One internal record against one broker fill with identical quantity and price.
    Exact,
    /// One internal record against several broker fills found by constrained subset search.
    Split,
    /// Broker echoed our order id; fills were grouped by that reference.
    ByRef,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum BreakKind {
    /// Linked fills exist but their total quantity is short of the booked quantity.
    QtyMismatch,
    /// Linked fills exceed the booked quantity.
    Overfill,
    /// Quantities reconcile but notional differs by more than the tolerance.
    PriceMismatch,
    /// Internal record with no broker confirmation.
    MissingConfirmation,
    /// Broker fill with no internal booking.
    UnbookedFill,
    /// Several equally good allocations exist; refusing to guess.
    Ambiguous,
    /// Broker fill with no exchange print.
    UnverifiedFill,
    /// Broker fill and exchange print disagree on economics.
    VenueMismatch,
    /// Exchange print with no broker fill.
    MissingBrokerConfirm,
    /// Event older than the retention horizon; cannot be reconciled safely.
    LateEvent,
    /// Same `event_id` re-used with a different payload.
    IdConflict,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum UnmatchReason {
    InternalAmended,
    InternalCancelled,
    FillAmended,
    FillCancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Outcome {
    Matched {
        match_id: u64,
        internal: u64,
        fills: Vec<u64>,
        kind: MatchKind,
        /// `sum(fill notional) - internal notional`, micro-units. Within tolerance by construction.
        notional_diff: i128,
    },
    /// A previous match was undone by a correction; its members are open again.
    Unmatched {
        match_id: u64,
        internal: u64,
        fills: Vec<u64>,
        reason: UnmatchReason,
    },
    Break {
        break_id: u64,
        kind: BreakKind,
        key: Option<Key>,
        internal: Option<u64>,
        fills: Vec<u64>,
        print: Option<u64>,
        /// For quantity breaks: booked vs confirmed. Otherwise informational.
        expected_qty: i64,
        actual_qty: i64,
        notional_diff: i128,
        /// Rejected event coordinates for `LateEvent` / `IdConflict`.
        source: Option<Source>,
        event_id: Option<u64>,
    },
    /// A previously declared break was invalidated by a correction or late data.
    Reopened { break_id: u64 },
}

/// An outcome stamped with its position in the output stream.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Output {
    /// Strictly increasing, gap-free. Downstream sinks dedupe on this.
    pub seq: u64,
    /// 1-based index of the input event that produced this output.
    pub input_seq: u64,
    pub outcome: Outcome,
}
