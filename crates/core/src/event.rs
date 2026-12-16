//! Input events and the reconciliation key.

use crate::money::{Notional, Price, Qty};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::hash::{Hash, Hasher};

/// Where a record came from.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Source {
    /// Our own booking system (the "blotter"). One record per parent execution.
    Internal,
    /// Broker confirmations. A parent may be confirmed as several partial fills.
    Broker,
    /// Exchange / venue drop copy. One print per broker fill.
    Exchange,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

/// Lifecycle action carried by an event.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Action {
    New,
    /// Replace the record with a newer version (correction).
    Amend,
    /// Withdraw the record entirely.
    Cancel,
}

/// A fixed-width ticker symbol (up to 8 ASCII bytes), cheap to copy and compare.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct Symbol(pub [u8; 8]);

impl Symbol {
    pub fn new(s: &str) -> Self {
        let mut b = [0u8; 8];
        let src = s.as_bytes();
        let n = src.len().min(8);
        b[..n].copy_from_slice(&src[..n]);
        Symbol(b)
    }
    pub fn as_str(&self) -> &str {
        let n = self.0.iter().position(|&c| c == 0).unwrap_or(8);
        std::str::from_utf8(&self.0[..n]).unwrap_or("?")
    }
}
impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl fmt::Debug for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.as_str())
    }
}

/// Nanoseconds since an arbitrary epoch. All engine time is *event time*; the
/// wall clock is never read, which is what makes replay deterministic.
pub type Nanos = i64;

/// One input record from any source.
///
/// The same struct is used for all three sources; fields that do not apply are zero.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Event {
    pub source: Source,
    /// Unique per source. Re-delivery of the same `event_id` is a duplicate and is dropped.
    pub event_id: u64,
    pub action: Action,
    /// Business identifier of the record, stable across amendments.
    pub id: u64,
    /// Monotonic per `id`; an amendment with a lower version than what we hold is stale.
    pub version: u32,
    /// When the trade happened (not when we received it).
    pub event_time: Nanos,
    pub symbol: Symbol,
    pub account: u32,
    pub side: Side,
    pub qty: Qty,
    pub price: Price,
    /// Broker only: the internal trade id the broker echoed back, `0` if missing.
    pub order_ref: u64,
    /// Broker only: the exchange execution id, `0` if missing.
    pub venue_ref: u64,
}

impl Event {
    pub fn key(&self) -> Key {
        Key {
            symbol: self.symbol,
            account: self.account,
            side: self.side,
        }
    }
    pub fn notional(&self) -> Notional {
        Notional::of(self.price, self.qty)
    }
    /// Deterministic 64-bit fingerprint of the full payload (FxHash has no random seed).
    pub fn fingerprint(&self) -> u64 {
        let mut h = rustc_hash::FxHasher::default();
        self.hash(&mut h);
        h.finish()
    }
}

/// Records can only match if they share a key.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Key {
    pub symbol: Symbol,
    pub account: u32,
    pub side: Side,
}
