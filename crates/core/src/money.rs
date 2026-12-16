//! Fixed-point financial arithmetic.
//!
//! Floating point is never used for prices, quantities or notionals. Prices are
//! stored as signed integers in units of 10^-6 (micro-dollars), which covers
//! equity sub-penny pricing (4 dp) and FX (5 dp) exactly. Notionals are `i128`
//! so `price * qty` can never overflow for realistic inputs.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Number of fractional decimal digits carried by [`Price`].
pub const PRICE_DECIMALS: u32 = 6;
/// Scale factor for [`Price`]: 1.0 == `PRICE_SCALE` raw units.
pub const PRICE_SCALE: i64 = 1_000_000;

/// A price in micro-units (10^-6 of the quote currency).
#[derive(Copy, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Price(pub i64);

/// A signed share/contract quantity.
#[derive(Copy, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Qty(pub i64);

/// `price * qty`, in micro-units. 128-bit to rule out overflow.
#[derive(Copy, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Notional(pub i128);

impl Price {
    pub const fn from_raw(raw: i64) -> Self {
        Price(raw)
    }
    pub const fn raw(self) -> i64 {
        self.0
    }
    /// Construct from whole units and micro-units, e.g. `Price::new(200, 125_000)` == 200.125.
    pub const fn new(units: i64, micros: i64) -> Self {
        Price(units * PRICE_SCALE + micros)
    }
}

impl Qty {
    pub const fn raw(self) -> i64 {
        self.0
    }
}

impl Notional {
    pub fn of(price: Price, qty: Qty) -> Self {
        Notional(price.0 as i128 * qty.0 as i128)
    }
    pub const fn raw(self) -> i128 {
        self.0
    }
    pub fn abs_diff(self, other: Notional) -> i128 {
        (self.0 - other.0).abs()
    }
}

impl std::ops::Add for Notional {
    type Output = Notional;
    fn add(self, o: Notional) -> Notional {
        Notional(self.0 + o.0)
    }
}
impl std::ops::AddAssign for Notional {
    fn add_assign(&mut self, o: Notional) {
        self.0 += o.0
    }
}
impl std::ops::Add for Qty {
    type Output = Qty;
    fn add(self, o: Qty) -> Qty {
        Qty(self.0 + o.0)
    }
}
impl std::ops::Sub for Qty {
    type Output = Qty;
    fn sub(self, o: Qty) -> Qty {
        Qty(self.0 - o.0)
    }
}
impl std::ops::AddAssign for Qty {
    fn add_assign(&mut self, o: Qty) {
        self.0 += o.0
    }
}
impl std::iter::Sum for Qty {
    fn sum<I: Iterator<Item = Qty>>(it: I) -> Qty {
        Qty(it.map(|q| q.0).sum())
    }
}
impl std::iter::Sum for Notional {
    fn sum<I: Iterator<Item = Notional>>(it: I) -> Notional {
        Notional(it.map(|n| n.0).sum())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    InvalidChar,
    TooManyDecimals,
    Overflow,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            ParseError::Empty => "empty input",
            ParseError::InvalidChar => "invalid character",
            ParseError::TooManyDecimals => "more than 6 decimal places",
            ParseError::Overflow => "value out of range",
        };
        f.write_str(s)
    }
}
impl std::error::Error for ParseError {}

/// Parse a decimal string into an integer scaled by 10^`decimals`, exactly.
fn parse_scaled(s: &str, decimals: u32) -> Result<i64, ParseError> {
    let s = s.trim();
    if s.is_empty() {
        return Err(ParseError::Empty);
    }
    let (neg, body) = match s.as_bytes()[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let (int_part, frac_part) = match body.find('.') {
        Some(i) => (&body[..i], &body[i + 1..]),
        None => (body, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(ParseError::Empty);
    }
    if frac_part.len() > decimals as usize {
        return Err(ParseError::TooManyDecimals);
    }
    let mut v: i64 = 0;
    for b in int_part.bytes().chain(frac_part.bytes()) {
        if !b.is_ascii_digit() {
            return Err(ParseError::InvalidChar);
        }
        v = v
            .checked_mul(10)
            .and_then(|x| x.checked_add((b - b'0') as i64))
            .ok_or(ParseError::Overflow)?;
    }
    for _ in frac_part.len()..decimals as usize {
        v = v.checked_mul(10).ok_or(ParseError::Overflow)?;
    }
    Ok(if neg { -v } else { v })
}

impl FromStr for Price {
    type Err = ParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_scaled(s, PRICE_DECIMALS).map(Price)
    }
}

impl FromStr for Qty {
    type Err = ParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_scaled(&s.replace(',', ""), 0).map(Qty)
    }
}

fn fmt_scaled(f: &mut fmt::Formatter<'_>, v: i128, scale: i128, decimals: usize) -> fmt::Result {
    let sign = if v < 0 { "-" } else { "" };
    let a = v.unsigned_abs();
    let scale = scale as u128;
    let int = a / scale;
    let frac = a % scale;
    if frac == 0 {
        return write!(f, "{sign}{int}");
    }
    let mut s = format!("{frac:0width$}", width = decimals);
    while s.ends_with('0') {
        s.pop();
    }
    write!(f, "{sign}{int}.{s}")
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_scaled(
            f,
            self.0 as i128,
            PRICE_SCALE as i128,
            PRICE_DECIMALS as usize,
        )
    }
}
impl fmt::Debug for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Price({self})")
    }
}
impl fmt::Display for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl fmt::Debug for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Qty({})", self.0)
    }
}
impl fmt::Display for Notional {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_scaled(f, self.0, PRICE_SCALE as i128, PRICE_DECIMALS as usize)
    }
}
impl fmt::Debug for Notional {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Notional({self})")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_display_roundtrip() {
        for s in ["200.125", "0.000001", "-3.5", "100", "200.11", "0"] {
            let p: Price = s.parse().unwrap();
            assert_eq!(p.to_string(), s);
        }
        assert_eq!(
            "200.125".parse::<Price>().unwrap(),
            Price::new(200, 125_000)
        );
        assert_eq!("1,000".parse::<Qty>().unwrap(), Qty(1000));
    }

    #[test]
    fn rejects_bad_input() {
        assert_eq!(
            "1.0000001".parse::<Price>(),
            Err(ParseError::TooManyDecimals)
        );
        assert_eq!("1.2x".parse::<Price>(), Err(ParseError::InvalidChar));
        assert_eq!("".parse::<Price>(), Err(ParseError::Empty));
        assert_eq!(
            "99999999999999999999".parse::<Price>(),
            Err(ParseError::Overflow)
        );
    }

    #[test]
    fn split_fill_notional_is_exact() {
        // The README example: 1,000 @ 200.125 vs 400 @ 200.11 + 600 @ 200.135.
        let parent = Notional::of("200.125".parse().unwrap(), Qty(1000));
        let a = Notional::of("200.11".parse().unwrap(), Qty(400));
        let b = Notional::of("200.135".parse().unwrap(), Qty(600));
        assert_eq!(parent, a + b);
        assert_eq!(parent.to_string(), "200125");
    }
}
