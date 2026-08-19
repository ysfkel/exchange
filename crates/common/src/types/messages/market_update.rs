use crate::types::{OrderId, OrderSide, Price, Priority, Qty, TickerId};
use zerocopy::{FromZeros, Immutable, IntoBytes, KnownLayout, Unaligned};

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, IntoBytes, Unaligned, Immutable, KnownLayout, FromZeros,
)]
#[repr(u8)]
pub enum MarketUpdateType {
    Invalid = 0,
    Clear = 1,
    Add = 2,
    Modify = 3,
    Cancel = 4,
    Trade = 5,
    /// Snapshot only. `order_id` is overloaded to carry the incremental
    /// sequence number this snapshot is consistent as of.
    SnapshotStart = 6,
    SnapshotEnd = 7,
}

#[derive(Debug, Clone, Copy, IntoBytes, Immutable, KnownLayout, FromZeros)]
#[repr(C)]
pub struct MEMarketUpdate {
    pub price: Price, // offset  0..16
    pub qty: Qty,     // offset 16..32
    /// `ORDER_ID_INVALID` on TRADE (anonymity). On SNAPSHOT_START / SNAPSHOT_END
    /// this field is overloaded to carry `last_inc_seq_num`.
    pub order_id: OrderId, // offset 32..40
    /// `PRIORITY_INVALID` on TRADE.
    pub priority: Priority, // offset 40..48
    pub ticker_id: TickerId, // offset 48..52
    pub update_type: MarketUpdateType, // offset 52
    pub side: OrderSide, // offset 53
    _padding: [u8; 10], // offset 54..64
}

impl Default for MEMarketUpdate {
    fn default() -> Self {
        Self {
            price: crate::types::PRICE_INVALID,
            qty: crate::types::QTY_INVALID,
            order_id: crate::types::ORDER_ID_INVALID,
            priority: crate::types::PRIORITY_INVALID,
            ticker_id: crate::types::TICKER_ID_INVALID,
            update_type: MarketUpdateType::Invalid,
            side: OrderSide::Unset,
            _padding: [0u8; 10],
        }
    }
}

impl MEMarketUpdate {
    /// Book-mutating update for a resting order (ADD / MODIFY / CANCEL).
    #[inline]
    pub fn book(
        update_type: MarketUpdateType,
        order_id: OrderId,
        ticker_id: TickerId,
        side: OrderSide,
        price: Price,
        qty: Qty,
        priority: Priority,
    ) -> Self {
        Self {
            price,
            qty,
            order_id,
            priority,
            ticker_id,
            update_type,
            side,
            _padding: [0u8; 10],
        }
    }

    /// Anonymous trade print. Identity is deliberately stripped: no order id,
    /// no priority. `side` is the *aggressor's* side; `price` is the resting
    /// order's price (the execution price).
    #[inline]
    pub fn trade(ticker_id: TickerId, side: OrderSide, price: Price, qty: Qty) -> Self {
        Self {
            price,
            qty,
            order_id: crate::types::ORDER_ID_INVALID,
            priority: crate::types::PRIORITY_INVALID,
            ticker_id,
            update_type: MarketUpdateType::Trade,
            side,
            _padding: [0u8; 10],
        }
    }
}

/// Unused for now — kept here so the Ch7 publisher has its wire type ready.
/// `seq_num` is assigned by `MarketDataPublisher` (incremental stream, monotonic)
/// or `SnapshotSynthesizer` (snapshot stream, resets every round).
#[derive(Debug, Clone, Copy, IntoBytes, Immutable, KnownLayout, FromZeros)]
#[repr(C)]
pub struct MDPMarketUpdate {
    pub update: MEMarketUpdate,
    pub seq_num: u64,
    _padding: [u8; 8],
}
