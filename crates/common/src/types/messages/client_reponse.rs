//! Private client response — the engine's internal format.
//!
//! Port of the book's `MEClientResponse` (Ch6 `client_response.h`).
//! Addressed to exactly one participant via `client_id`. The order server
//! wraps it in `OMClientResponse` with a per-client sequence number before
//! writing it to that client's socket.

use crate::types::{ClientId, OrderId, OrderSide, Price, Qty, TickerId};
use zerocopy::{FromZeros, Immutable, IntoBytes, KnownLayout, Unaligned};

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, IntoBytes, Unaligned, Immutable, KnownLayout, FromZeros,
)]
#[repr(u8)]
pub enum ClientResponseType {
    Invalid = 0,
    Accepted = 1,
    Canceled = 2,
    Filled = 3,
    CancelRejected = 4,
    /// Order rejected before it reached the book (e.g. price outside the
    /// session band). Not in the book — added for the `add()` entry guard.
    Rejected = 5,
}

#[derive(Debug, Clone, Copy, IntoBytes, Immutable, KnownLayout, FromZeros)]
#[repr(C)]
pub struct MEClientResponse {
    pub price: Price, // offset  0..16
    /// Quantity executed by *this* event. 0 on ACCEPTED / CANCELED.
    pub exec_qty: Qty, // offset 16..32
    /// Quantity still resting after this event.
    pub leaves_qty: Qty, // offset 32..48
    pub client_order_id: OrderId, // offset 48..56
    pub market_order_id: OrderId, // offset 56..64
    /// Routing key. The order server uses this to pick the destination socket.
    pub client_id: ClientId, // offset 64..68
    pub ticker_id: TickerId, // offset 68..72
    pub response_type: ClientResponseType, // offset 72
    pub side: OrderSide, // offset 73
    _padding: [u8; 6], // offset 74..80
}

impl Default for MEClientResponse {
    fn default() -> Self {
        Self {
            price: crate::types::PRICE_INVALID,
            exec_qty: 0,
            leaves_qty: 0,
            client_order_id: crate::types::ORDER_ID_INVALID,
            market_order_id: crate::types::ORDER_ID_INVALID,
            client_id: crate::types::CLIENT_ID_INVALID,
            ticker_id: crate::types::TICKER_ID_INVALID,
            response_type: ClientResponseType::Invalid,
            side: OrderSide::Unset,
            _padding: [0u8; 6],
        }
    }
}

impl MEClientResponse {
    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn new(
        response_type: ClientResponseType,
        client_id: ClientId,
        ticker_id: TickerId,
        client_order_id: OrderId,
        market_order_id: OrderId,
        side: OrderSide,
        price: Price,
        exec_qty: Qty,
        leaves_qty: Qty,
    ) -> Self {
        Self {
            price,
            exec_qty,
            leaves_qty,
            client_order_id,
            market_order_id,
            client_id,
            ticker_id,
            response_type,
            side,
            _padding: [0u8; 6],
        }
    }
}

/// Ch7 wire type. `seq_num` is per-client and owned by `OrderServer`.
#[derive(Debug, Clone, Copy, IntoBytes, Immutable, KnownLayout, FromZeros)]
#[repr(C)]
pub struct OMClientResponse {
    pub response: MEClientResponse, // offset  0..80
    pub seq_num: u64,               // offset 80..88
    _padding: [u8; 8],              // offset 88..96
}
