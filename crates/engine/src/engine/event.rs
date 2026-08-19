
//! Output channel for `OrderBook`.
//!
//! The book's `MEOrderBook` holds a raw `matching_engine_` back-pointer and
//! calls `sendClientResponse()` / `sendMarketUpdate()` from inside `match()`.
//! That is a parent -> child -> parent cycle, which we can't express in safe
//! Rust while `MatchingEngine` owns `Vec<OrderBook>` by value.
//!
//! Instead, `OrderBook` methods take `&mut EventBuf` and push into it.
//! `MatchingEngine` drains the buffer after each order and routes each event to
//! its stream. `OrderBook` never learns that queues, sockets, or sequence
//! numbers exist — which also means tests can pass a local `EventBuf` and
//! assert on emissions.

use common::types::{MEClientResponse, MEMarketUpdate};

/// One thing the book emits. A single fill produces four of these:
/// two `Client` (one per counterparty) and two `Market` (TRADE + CANCEL|MODIFY).
#[derive(Debug, Clone, Copy, Default)]
pub enum EngineEvent {
    /// Never emitted. Exists so `EventBuf` can be `Default`-constructed.
    #[default]
    Invalid,
    /// Private. Routed to one participant by `MEClientResponse::client_id`.
    Client(MEClientResponse),
    /// Public. Broadcast to every market data subscriber.
    Market(MEMarketUpdate),
}

/// Pre-sized scratch buffer, reused for every order.
///
/// Backed by a `Vec` rather than a fixed array on purpose. The number of events
/// one order can produce is *unbounded* — an aggressor sweeping the book emits
/// four events per resting order consumed, and a book can hold `ME_MAX_ORDER_IDS`
/// of them. A fixed array would have to either panic on a legitimate large
/// order or be sized for the pathological case.
///
/// `Vec` capacity is a high-water mark: `clear()` sets `len = 0` and keeps the
/// allocation, and the `Vec` never shrinks. So after warmup this allocates
/// exactly zero times in steady state, and a rare deep sweep pays one realloc
/// that is then permanently amortized. That is strictly better than a fixed
/// array here — same steady-state cost, no correctness cliff.
#[derive(Debug)]
pub struct EventBuf {
    events: Vec<EngineEvent>,
}

/// Enough for a fill sweeping ~255 price levels before the first realloc.
const INITIAL_EVENT_CAPACITY: usize = 1024;

impl Default for EventBuf {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBuf {
    #[inline]
    pub fn new() -> Self {
        Self {
            events: Vec::with_capacity(INITIAL_EVENT_CAPACITY),
        }
    }

    #[inline]
    pub fn client(&mut self, r: MEClientResponse) {
        self.events.push(EngineEvent::Client(r));
    }

    #[inline]
    pub fn market(&mut self, u: MEMarketUpdate) {
        self.events.push(EngineEvent::Market(u));
    }

    /// Reset for the next order. Keeps the allocation.
    #[inline]
    pub fn clear(&mut self) {
        self.events.clear();
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.events.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = &EngineEvent> {
        self.events.iter()
    }

    /// Test helper: every `Client` event, in emission order.
    #[cfg(test)]
    pub fn client_responses(&self) -> Vec<MEClientResponse> {
        self.events
            .iter()
            .filter_map(|e| match e {
                EngineEvent::Client(r) => Some(*r),
                _ => None,
            })
            .collect()
    }

    /// Test helper: every `Market` event, in emission order.
    #[cfg(test)]
    pub fn market_updates(&self) -> Vec<MEMarketUpdate> {
        self.events
            .iter()
            .filter_map(|e| match e {
                EngineEvent::Market(u) => Some(*u),
                _ => None,
            })
            .collect()
    }
}
