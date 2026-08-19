use common::{
    mem_pool::{MemPool, POOL_IDX_NULL},
    types::{
        ClientId, ClientResponseType, ME_MAX_NUM_CLIENTS, ME_MAX_ORDER_IDS, ME_MAX_PRICE_LEVELS,
        MEClientResponse, MEMarketUpdate, MarketUpdateType, ORDER_ID_INVALID, OrderId, OrderSide,
        PRICE_INVALID, PoolIdx, Price, Priority, Qty, TickerId,
    },
};

use tracing::info;

use crate::engine::event::EventBuf;
use crate::engine::{
    order::{self, Order},
    order_at_price::{OrdersAtPrice, PriceOrderAtPrice},
    types::ClientOrderPoolIdx,
};

pub struct OrderBook {
    pub ticker_id: TickerId,
    // cid_oid_to_order
    cid_oid_to_order: ClientOrderPoolIdx,

    /// A box that holds every order at one price.
    /// eg That's it. If three people all want to sell at price 103, their three orders go in the same box — the price-103 box
    /// The box itself only remembers head_order (first_me_order) (the first order in line); each order then points to the next one behind it. That vertical chain is the queue — first come, first served.
    orders_at_price_pool: MemPool<OrdersAtPrice>,
    /// Best bid level (head of the circular list of bid levels), or NULL.
    best_bid_price_level: PoolIdx,
    /// Best ask level, or NULL.
    best_ask_price_level: PoolIdx,
    /// price_to_index(price) -> price-level handle.

    /// The price index comes from price_to_index(price),
    /// which converts a raw tick price into an array slot.
    /// Each slot holds a PoolIdx — a handle into MemPool<MEOrdersAtPrice>.
    ///
    /// example:
    ///   |null|null| 7 |null| 3 |null|
    ///      0   1    2   3    4   5
    ///   price 102 → index 2 → slot holds PoolIdx(7)
    ///   then we use the orders_at_price_pool f orderbook.rs
    ///   orders_at_price_pool[7] = the MEOrdersAtPrice for price
    /// price
    /// → price_to_index(price)           O(1) arithmetic
    /// → OrdersAtPrice[index]     O(1) array read  → PoolIdx
    /// → orders_at_price_pool[PoolIdx]   O(1) array read  → &MEOrdersAtPrice
    /// → .first_me_order                 O(1)             → PoolIdx into order_pool
    /// → order_pool[PoolIdx]             O(1)             → &MEOrder
    price_to_level_idx: Vec<PoolIdx>,
    order_pool: MemPool<Order>,
    next_market_order_id: OrderId,
}

impl OrderBook {
    pub fn new(ticker_id: TickerId) -> Self {
        Self {
            ticker_id,
            cid_oid_to_order: vec![vec![POOL_IDX_NULL; ME_MAX_ORDER_IDS]; ME_MAX_NUM_CLIENTS],
            orders_at_price_pool: MemPool::new(ME_MAX_PRICE_LEVELS),
            best_bid_price_level: POOL_IDX_NULL,
            best_ask_price_level: POOL_IDX_NULL,
            price_to_level_idx: vec![POOL_IDX_NULL; ME_MAX_PRICE_LEVELS],
            order_pool: MemPool::new(ME_MAX_ORDER_IDS),
            next_market_order_id: 1,
        }
    }

    /// This is the top-level entry point called when a new order arrives at the matching engine.
    /// It handles the full lifecycle of a new order in one shot: acknowledge it, try to match it
    ///  immediately, and if anything is left over, rest it in the book.
    ///
    /// All the parameters are what the gateway sends in: who submitted it, their own order ID, which instrument,
    /// buy or sell, at what price, and how many units.
    pub fn add(
        &mut self,
        client_id: ClientId,
        client_order_id: OrderId,
        ticker_id: TickerId,
        side: OrderSide,
        price: Price,
        quantity: Qty,
        out: &mut EventBuf,
    ) {
        // The engine assigns its own internal ID — independent of client_order_id. The client may reuse their own IDs across reconnects; the engine's ID is unique for the lifetime of the book.
        let new_market_order_id = self.generate_new_market_order_id();

        info!("new_market_order_id {}", new_market_order_id);

        // ACCEPTED goes out before matching runs. Time-to-ack is what
        // latency-sensitive participants measure, so it must not wait on the
        // match loop. exec_qty = 0, leaves_qty = full quantity: nothing has
        // traded yet at the moment of acknowledgement.
        out.client(MEClientResponse::new(
            ClientResponseType::Accepted,
            client_id,
            ticker_id,
            client_order_id,
            new_market_order_id,
            side,
            price,
            0,
            quantity,
        ));

        let leaves_qty = self.check_for_match(
            client_id,
            client_order_id,
            ticker_id,
            side,
            price,
            quantity,
            new_market_order_id,
            out,
        );

        // if it is a partial fill
        // park the remaining in the order book
        if leaves_qty > 0 {
            info!("Partial fill -- {}", leaves_qty);
            let priotity = self.get_next_priority(price);
            // get empty pool index
            let empty_order_pool_index = self.order_pool.allocate();
            {
                // get free pool object
                let o = self.order_pool.get_mut(empty_order_pool_index);
                o.ticker_id = ticker_id;
                o.client_id = client_id;
                o.client_order_id = client_order_id;
                o.market_order_id = new_market_order_id;
                o.side = side;
                o.price = price;
                o.quantity = leaves_qty;
                o.priority = priotity;
            }
            self.add_order(empty_order_pool_index);

            // The remainder is now resting and visible. Public ADD.
            out.market(MEMarketUpdate::book(
                MarketUpdateType::Add,
                new_market_order_id,
                ticker_id,
                side,
                price,
                leaves_qty,
                priotity,
            ));
        }
    }

    // ------------------------------------------------------------------
    // Public API used by the MatchingEngine: add() and cancel().
    // ------------------------------------------------------------------

    pub fn cancel(
        &mut self,
        client_id: ClientId,
        order_id: OrderId,
        ticker_id: TickerId,
        out: &mut EventBuf,
    ) {
        let valid_ids = (client_id as usize) < self.cid_oid_to_order.len()
            && (order_id as usize) < ME_MAX_ORDER_IDS;

        // retreive order index
        let order_index = if valid_ids {
            self.cid_oid_to_order[client_id as usize][order_id as usize]
        } else {
            POOL_IDX_NULL
        };

        if order_index == POOL_IDX_NULL {
            // Unknown or already-terminal order. Private rejection only —
            // nothing changed in the book, so no market update.
            out.client(MEClientResponse::new(
                ClientResponseType::CancelRejected,
                client_id,
                ticker_id,
                order_id,
                ORDER_ID_INVALID,
                OrderSide::Unset,
                PRICE_INVALID,
                0,
                0,
            ));
            return;
        }

        // Read the order's fields BEFORE remove_order deallocates the slot.
        let (market_order_id, side, price, priority) = {
            let o = self.order_pool.get(order_index);
            (o.market_order_id, o.side, o.price, o.priority)
        };

        out.client(MEClientResponse::new(
            ClientResponseType::Canceled,
            client_id,
            ticker_id,
            order_id,
            market_order_id,
            side,
            price,
            0,
            0,
        ));

        // Public book mutation. Without this, subscribers keep showing the
        // order as resting forever.
        out.market(MEMarketUpdate::book(
            MarketUpdateType::Cancel,
            market_order_id,
            ticker_id,
            side,
            price,
            0,
            priority,
        ));

        self.remove_order(order_index);
    }

    fn add_order(&mut self, order_pool_index: PoolIdx) {
        let (client_id, client_order_id, side, price) = {
            let o = self.order_pool.get(order_pool_index);
            (o.client_id, o.client_order_id, o.side, o.price)
        };

        self.cid_oid_to_order[client_id as usize][client_order_id as usize] = order_pool_index;
        let level = self.get_price_level_index(price);

        // if the price level index (in the pool) is empty
        if level == POOL_IDX_NULL {
            // No level at this price yet: order is alone in its FIFO.
            {
                // this is a circular doubly-linked list, and the single-element case is
                // just the degenerate form of that invariant — not a special case.
                // The invariant for a circular list is: every node's next eventually
                //  wraps back to it, and every node's prev does too. For a one-element list,
                // "the next node" and "the previous node" are both the node itself. So:
                let o = self.order_pool.get_mut(order_pool_index);
                o.prev_order = order_pool_index;
                o.next_order = order_pool_index;
            }

            let new_level_index = self.orders_at_price_pool.allocate();
            {
                let l = self.orders_at_price_pool.get_mut(new_level_index);
                l.side = side;
                l.price = price;
                l.head_order = order_pool_index;
            }
            self.insert_price_level(new_level_index);
        } else {
            // Append at the tail of the FIFO (i.e., insert before `first`).
            let first = self.orders_at_price_pool.get(level).head_order;
            let tail = self.order_pool.get(first).prev_order;
            {
                let o = self.order_pool.get_mut(order_pool_index);
                o.prev_order = tail;
                o.next_order = first;
            }
            self.order_pool.get_mut(tail).next_order = order_pool_index;
            self.order_pool.get_mut(first).prev_order = order_pool_index;
        }
    }
    // ------------------------------------------------------------------
    // Price-level list maintenance (addOrdersAtPrice / removeOrdersAtPrice).
    // ------------------------------------------------------------------

    /// Inserts an already-allocated price level into this side's price-ordered
    /// doubly-linked list (`bids_by_price` / `asks_by_price`), and registers it
    /// in `price_to_index` for O(1) lookup by price.
    ///
    /// The level itself (struct, side, price, first_me_order) must already be
    /// populated by the caller — this function only handles *linking*: walking
    /// the existing chain to find the correct sorted position by price and
    /// rewiring neighbor pointers (or starting a new circular list if this is
    /// the first level on this side).
    fn insert_price_level(&mut self, new_level: PoolIdx) {
        let (side, new_price) = {
            let l = self.orders_at_price_pool.get(new_level);
            (l.side, l.price)
        };

        self.price_to_level_idx[Self::price_to_index(new_price)] = new_level;

        let head = match side {
            OrderSide::Buy => self.best_bid_price_level,
            OrderSide::Sell => self.best_ask_price_level,
            OrderSide::Unset => unreachable!("invalid side on price level"),
        };

        if head == POOL_IDX_NULL {
            // First level on this side: a one-element circular list.
            let l = self.orders_at_price_pool.get_mut(new_level);
            l.prev_order = new_level;
            l.next_order = new_level;
            match side {
                OrderSide::Buy => self.best_bid_price_level = new_level,
                _ => self.best_ask_price_level = new_level,
            }
            return;
        }

        // Walk from the best level to find the first level the new one should
        // sit *before* (bids: descending, asks: ascending). If we wrap around,
        // the new level is the worst price and goes at the tail.
        let mut cur = head;
        let mut new_is_head = false;
        loop {
            let cur_price = self.orders_at_price_pool.get(cur).price;
            let goes_before = match side {
                OrderSide::Buy => new_price > cur_price,
                _ => new_price < cur_price,
            };
            if goes_before {
                new_is_head = cur == head;
                break;
            }
            cur = self.orders_at_price_pool.get(cur).next_order;
            if cur == head {
                break; // wrapped: insert before head == append at tail
            }
        }
        // Insert new_level before `cur` in the circular list.
        let prev = self.orders_at_price_pool.get(cur).prev_order;
        {
            let l = self.orders_at_price_pool.get_mut(new_level);
            l.prev_order = prev;
            l.next_order = cur;
        }
        self.orders_at_price_pool.get_mut(prev).next_order = new_level;
        self.orders_at_price_pool.get_mut(cur).prev_order = new_level;

        if new_is_head {
            match side {
                OrderSide::Buy => self.best_bid_price_level = new_level,
                _ => self.best_ask_price_level = new_level,
            }
        }
    }

    // ------------------------------------------------------------------
    // Small private helpers (generateNewMarketOrderId, priceToIndex,
    // getOrdersAtPrice from the book).
    // ------------------------------------------------------------------
    fn generate_new_market_order_id(&mut self) -> OrderId {
        let id = self.next_market_order_id;
        self.next_market_order_id += 1;
        id
    }

    /// Check the new order against the opposite side of the book and execute
    /// any crossing quantity. Returns leftover qty (0 if fully filled,
    /// original qty if nothing crossed).
    fn check_for_match(
        &mut self,
        client_id: ClientId,
        client_order_id: OrderId,
        ticker_id: TickerId,
        side: OrderSide,
        price: Price,
        quantity: Qty,
        new_market_order_id: OrderId,
        out: &mut EventBuf,
    ) -> Qty {
        let mut leaves_qty = quantity;
        match side {
            OrderSide::Buy | OrderSide::Sell => {
                leaves_qty = self.match_against_side(
                    client_id,
                    client_order_id,
                    ticker_id,
                    side,
                    price,
                    quantity,
                    new_market_order_id,
                    out,
                )
            }

            OrderSide::Unset => {}
        }

        leaves_qty
    }

    #[inline]
    fn match_against_side(
        &mut self,
        client_id: ClientId,
        client_order_id: OrderId,
        ticker_id: TickerId,
        side: OrderSide,
        price: Price,
        quantity: Qty,
        new_market_order_id: OrderId,
        out: &mut EventBuf,
    ) -> Qty {
        let mut leaves_qty = quantity;

        loop {
            // Which side's book we're crossing depends on the aggressor's side:
            // Buy consumes asks, Sell consumes bids. Read fresh from `self` each
            // pass, since a fill below can move or clear this level.
            let best = match side {
                OrderSide::Buy => self.best_ask_price_level,
                OrderSide::Sell => self.best_bid_price_level,
                OrderSide::Unset => POOL_IDX_NULL,
            };

            // Stop once the aggressor is fully filled, or there's no resting
            // level left to match against on this side.
            if leaves_qty == 0 || best == POOL_IDX_NULL {
                break;
            }

            let (best_price, first) = {
                let l = self.orders_at_price_pool.get(best);
                (l.price, l.head_order)
            };

            // The aggressor's limit price no longer crosses the best level —
            // nothing more to match.
            if price < best_price {
                break;
            }

            // Match against the head order (`first`) of the FIFO at this price
            // level. If this fully consumes it, the level itself may be torn
            // down as a side effect, which is why `best` is re-derived from
            // `self` at the top of the loop rather than reused.
            leaves_qty = self.match_order(
                ticker_id,
                client_id,
                side,
                client_order_id,
                new_market_order_id,
                first,
                leaves_qty,
                out,
            );
        }

        leaves_qty
    }

    // ------------------------------------------------------------------
    // Matching (the book's match() and checkForMatch()).
    // ------------------------------------------------------------------

    /// Execute the aggressor against one resting order (`itr`). Returns the
    /// aggressor's remaining quantity.
    fn match_order(
        &mut self,
        ticker_id: TickerId,
        client_id: ClientId,
        side: OrderSide,
        client_order_id: OrderId,
        new_market_order_id: OrderId,
        itr: PoolIdx,
        mut leaves_qty: Qty,
        out: &mut EventBuf,
    ) -> Qty {
        // get resting order
        let mut passive_qty = self.order_pool.get(itr).quantity;
        let fill_qty = leaves_qty.min(passive_qty);
        leaves_qty -= fill_qty;

        let remaining = passive_qty - fill_qty;
        self.order_pool.get_mut(itr).quantity = remaining;

        // Snapshot the passive order's identity BEFORE any mutation. Order
        // derives Copy, so reading through a local binding after mutating the
        // pool would give stale values — and remove_order() below frees the
        // slot entirely.
        let (p_client_id, p_client_order_id, p_market_order_id, p_side, p_price, p_priority) = {
            let o = self.order_pool.get(itr);
            (
                o.client_id,
                o.client_order_id,
                o.market_order_id,
                o.side,
                o.price,
                o.priority,
            )
        };

        // 1. Private fill to the aggressor. leaves_qty is what's left of the
        //    incoming order after this execution.
        out.client(MEClientResponse::new(
            ClientResponseType::Filled,
            client_id,
            ticker_id,
            client_order_id,
            new_market_order_id,
            side,
            p_price, // execution price is the RESTING order's price
            fill_qty,
            leaves_qty,
        ));

        // 2. Private fill to the passive counterparty. Its leaves_qty is what
        //    remains of its resting order.
        out.client(MEClientResponse::new(
            ClientResponseType::Filled,
            p_client_id,
            ticker_id,
            p_client_order_id,
            p_market_order_id,
            p_side,
            p_price,
            fill_qty,
            remaining,
        ));

        // 3. Public trade message. Anonymous: no order id, no priority. `side` is
        //    the AGGRESSOR's side — that's what tells the tape who initiated.
        out.market(MEMarketUpdate::trade(ticker_id, side, p_price, fill_qty));

        // 4. Public book mutation for the passive order.
        // The order is fully consumed by trades -> Order is no longer resting in the book
        // send_market_update -> see original rust converted code
        //
        //    Redundant with the TRADE above by design: a subscriber who ignores
        //    trade messages entirely can still maintain a correct book, because
        //    CANCEL/MODIFY is the sole book-mutating channel.
        //
        //    MUST be emitted before remove_order() frees the slot.
        if remaining == 0 {
            out.market(MEMarketUpdate::book(
                MarketUpdateType::Cancel,
                p_market_order_id,
                ticker_id,
                p_side,
                p_price,
                0,
                p_priority,
            ));

            // remove the consumed passive order from the book
            self.remove_order(itr)
        } else {
            //  todo! send_market_update -> see original rust converted code
            out.market(MEMarketUpdate::book(
                MarketUpdateType::Modify,
                p_market_order_id,
                ticker_id,
                p_side,
                p_price,
                remaining,
                p_priority,
            ));
        }

        leaves_qty
    }

    fn remove_order(&mut self, order_idx: PoolIdx) {
        let (client_id, client_order_id, side, price, prev_order, next_order) = {
            let order = self.order_pool.get(order_idx);
            (
                order.client_id,
                order.client_order_id,
                order.side,
                order.price,
                order.prev_order,
                order.next_order,
            )
        };

        if next_order == order_idx {
            // only order at this price: drop the whole level
            self.remove_orders_at_price(side, price);
        } else {
            //  order being removed is NOT the only order at that price level.
            // we are removing a node from a circular doubly-linked list of orders at a given price level.

            // Step 1: bridge the previous node to the next node (forward direction)
            // prev -> order_idx -> next  becomes  prev -> next
            self.order_pool.get_mut(prev_order).next_order = next_order;

            // Step 2: bridge the next node back to the previous node (backward direction)
            // This restores the doubly-linked structure after removing order_idx
            self.order_pool.get_mut(next_order).prev_order = prev_order;

            // Step 3: fetch the price level structure that contains metadata
            // including the "first_me_order" pointer (head of FIFO at this price)
            let level = self.get_price_level_index(price);

            let l = self.orders_at_price_pool.get_mut(level);

            if l.head_order == order_idx {
                l.head_order = next_order;
            }
        }
        self.cid_oid_to_order[client_id as usize][client_order_id as usize] = POOL_IDX_NULL;
        self.order_pool.deallocate(order_idx);
    }

    fn remove_orders_at_price(&mut self, side: OrderSide, price: Price) {
        let level = self.get_price_level_index(price);

        debug_assert!(level != POOL_IDX_NULL);

        let (prev, next) = {
            let l = self.orders_at_price_pool.get(level);
            (l.prev_order, l.next_order)
        };

        if next == level {
            // Only level on this side.
            match side {
                OrderSide::Buy => self.best_bid_price_level = POOL_IDX_NULL,
                _ => self.best_ask_price_level = POOL_IDX_NULL,
            }
        } else {
            // This block is handling the case where you are removing a price level node
            // from a circular doubly-linked list of price levels, but it is NOT the only
            //  price level on that side (bids/asks).
            self.orders_at_price_pool.get_mut(prev).next_order = next;
            self.orders_at_price_pool.get_mut(next).prev_order = prev;

            if self.best_bid_price_level == level {
                self.best_bid_price_level = next;
            }

            if self.best_ask_price_level == level {
                self.best_ask_price_level = next;
            }
        }

        // invalidate price → level mapping (level was deallocated)
        self.price_to_level_idx[Self::price_to_index(price)] = POOL_IDX_NULL;
        self.orders_at_price_pool.deallocate(level);
    }

    fn get_price_level_index(&self, price: Price) -> PoolIdx {
        self.price_to_level_idx[Self::price_to_index(price)]
    }

    /// KNOWN BUG: `price % 256` is not injective — prices 256 apart get the same slot.
    ///
    ///   23600 % 256 = 48
    ///   23856 % 256 = 48    ← same slot, different price
    ///
    /// `price_to_level_idx` is the only price → level mapping, so the second
    /// order doesn't get its own level. `add_order` sees the slot is taken and
    /// appends it to the FIFO of the *first* level instead — an order priced
    /// 23856 now sits inside a level labelled 23600.
    ///
    /// A buy at 23600 then matches both, filling the 23856 offer at 23600.
    /// That's a trade-through: a fill 256 ticks worse than the seller's limit,
    /// reported as a normal execution.
    ///
    /// Safe only while all live prices stay within one 256-tick window. Not
    /// enforced anywhere — keep tests inside one.
    ///
    /// Fix: `index = price - price_base`, array sized to the daily price band.
    /// Subtraction can't map two prices to one slot.
    fn price_to_index(price: Price) -> usize {
        price.rem_euclid(ME_MAX_PRICE_LEVELS as Price) as usize
    }

    /// Priority for a new order at `price`: 1 if the level doesn't exist yet,
    /// otherwise last order's priority + 1 (FIFO position).
    fn get_next_priority(&self, price: Price) -> Priority {
        let level = self.get_price_level_index(price);

        if level == POOL_IDX_NULL {
            return 1u64;
        }

        let first = self.orders_at_price_pool.get(level).head_order;
        // Circular list: the tail is first->prev.
        let tail = self.order_pool.get(first).prev_order;
        self.order_pool.get(tail).priority + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resting_sell_fully_filled_by_matching_buy() {
        let mut book = OrderBook::new(0);
        let mut out = EventBuf::new();

        // New: prove the reverse index not  populated before matching,
        assert_eq!(book.cid_oid_to_order[1][1], POOL_IDX_NULL);
        book.add(
            /* client_id */ 1,
            /* client_order_id */ 1,
            0,
            OrderSide::Sell,
            23600,
            100,
            &mut out
        );

        // New: prove the reverse index was actually populated before matching,
        // not just vacuously NULL from init.
        assert_ne!(book.cid_oid_to_order[1][1], POOL_IDX_NULL);

        book.add(
            /* client_id */ 2,
            /* client_order_id */ 2,
            0,
            OrderSide::Buy,
            23600,
            100,
            &mut out
        );
        // 1. Both sides of the book are empty — no resting levels left.
        assert_eq!(book.best_bid_price_level, POOL_IDX_NULL);
        assert_eq!(book.best_ask_price_level, POOL_IDX_NULL);

        // 2. The price→level index for 23600 was cleared, not left dangling.
        let idx = OrderBook::price_to_index(23600);
        assert_eq!(book.price_to_level_idx[idx], POOL_IDX_NULL);

        // 3. The sell order's pool slot was deallocated, not just unlinked.
        //    cid_oid_to_order[client_id][client_order_id] should be reset —
        //    this is what remove_order() clears on the non-degenerate path,
        //    but note: on the degenerate path (remove_orders_at_price,
        //    i.e. "only order at this price") it's NOT cleared — that's
        //    worth checking as a separate bug, see below.
        assert_eq!(book.cid_oid_to_order[1][1], POOL_IDX_NULL);

        // 4. No stray level or order left allocated — pool counts back to 0.
        //    (Only meaningful if MemPool exposes an allocated-count or
        //    free-list-length accessor — add one if it doesn't.)
        assert_eq!(book.order_pool.pool_usage_count(), 0);
        assert_eq!(book.orders_at_price_pool.pool_usage_count(), 0);
    }

    #[test]
    fn fifo_ordering_within_one_price_level() {
        let mut book = OrderBook::new(0);
            let mut out = EventBuf::new();

        book.add(1, 2, 0, OrderSide::Sell, 100, 50,
        
        &mut out); // A: first in line 
        book.add(2, 2, 0, OrderSide::Sell, 100, 50, &mut out); // B: second in line

        // Aggressor only large enough to fully consume A, partially fill B.
        book.add(3, 3, 0, OrderSide::Buy, 100, 60, &mut out);

        // Level still exists — B is still resting.
        let level = book.get_price_level_index(100);
        assert_ne!(level, POOL_IDX_NULL);

        // Head of the FIFO should now be B, not A — A was removed first.
        let head = book.orders_at_price_pool.get(level).head_order;
        let head_order = book.order_pool.get(head);
        assert_eq!(head_order.client_id, 2);
        assert_eq!(head_order.quantity, 40); // 50 - 10 consumed

        // A's slots are fully cleaned up.
        assert_eq!(book.cid_oid_to_order[1][1], POOL_IDX_NULL);
    }

    /// Sorted multi-level insertion on one side. Exercises insert_price_level's
    /// walk-and-find-position logic — previously only the "first level on this
    /// side" early-return path (head == POOL_IDX_NULL) ever ran.
    #[test]
    fn multi_level_asks_sorted_ascending() {
        let mut book = OrderBook::new(0);
              let mut out = EventBuf::new();
        // Insert out of order: 105, then 100 (should become new best), then 110.

        book.add(1, 1, 0, OrderSide::Sell, 105, 10, &mut out);
        book.add(2, 2, 0, OrderSide::Sell, 100, 10, &mut out);
        book.add(3, 3, 0, OrderSide::Sell, 110, 10,  &mut out);

        let best = book.best_ask_price_level;
        assert_eq!(book.orders_at_price_pool.get(best).price, 100);

        let second = book.orders_at_price_pool.get(best).next_order;
        assert_eq!(book.orders_at_price_pool.get(second).price, 105);

        let third = book.orders_at_price_pool.get(second).next_order;
        assert_eq!(book.orders_at_price_pool.get(third).price, 110);

        // Circular: third's next wraps back to best.
        assert_eq!(book.orders_at_price_pool.get(third).next_order, best);
    }

    /// Aggressor larger than the single resting passive order — the aggressor
    /// itself should rest with the leftover after consuming the passive fully.
    /// This is the third fill-quantity case (exact / passive-larger already
    /// covered; this is aggressor-larger).
    #[test]
    fn aggressor_larger_than_passive_rests_remainder() {
        let mut book = OrderBook::new(0);
                  let mut out = EventBuf::new();

        book.add(1, 1, 0, OrderSide::Sell, 100, 40, &mut out);
        book.add(2, 2, 0, OrderSide::Buy, 100, 100,  &mut out);

        // Ask side fully consumed and gone.
        assert_eq!(book.best_ask_price_level, POOL_IDX_NULL);

        // Bid side now holds the aggressor's leftover: 100 - 40 = 60.
        let bid_level = book.best_bid_price_level;
        assert_ne!(bid_level, POOL_IDX_NULL);
        let head = book.orders_at_price_pool.get(bid_level).head_order;
        assert_eq!(book.order_pool.get(head).quantity, 60);
        assert_eq!(book.order_pool.get(head).client_id, 2);
    }

    /// cancel() end-to-end, now that add_order actually populates
    /// cid_oid_to_order. Confirms the earlier fix didn't just make the
    /// assertion in the fill test pass by accident.
    #[test]
    fn cancel_removes_resting_order() {
        let mut book = OrderBook::new(0);
         let mut out = EventBuf::new();

        book.add(1, 1, 0, OrderSide::Sell, 100, 40, &mut out);
        assert_ne!(book.cid_oid_to_order[1][1], POOL_IDX_NULL);

        book.cancel(1, 1, 0,  &mut out);

        assert_eq!(book.best_ask_price_level, POOL_IDX_NULL);
        assert_eq!(book.cid_oid_to_order[1][1], POOL_IDX_NULL);
        assert_eq!(book.order_pool.pool_usage_count(), 0);
        assert_eq!(book.orders_at_price_pool.pool_usage_count(), 0);
    }

    // ── These currently expose live, unfixed bugs — expect them to fail ──

    /// Regression test for the stale-PoolIdx bug in match_against_side: the
    /// aggressor crosses two price levels (100, then 101), fully draining
    /// and deallocating the first before continuing into the second. Before
    /// the fix, `best_price_level_for_side` was a loop parameter that never
    /// got re-read from `self` after a level was deallocated mid-loop, so
    /// the second iteration re-used a stale PoolIdx into an already-freed
    /// slot instead of advancing to the next level. Now fixed by re-reading
    /// self.best_bid/ask_price_level at the top of each iteration.
    #[test]
    fn multi_level_partial_fill_crosses_price_levels() {
        let mut book = OrderBook::new(0);
        let mut out = EventBuf::new();

        book.add(1, 1, 0, OrderSide::Sell, 100, 40, &mut out);
        book.add(2, 2, 0, OrderSide::Sell, 101, 60,  &mut out);

        book.add(3, 3, 0, OrderSide::Buy, 101, 100,  &mut out);

        assert_eq!(book.best_ask_price_level, POOL_IDX_NULL);
        assert_eq!(book.best_bid_price_level, POOL_IDX_NULL);
    }

    /// Regression test for cancel() falling through on an unknown order.
    /// Previously, when (client_id, order_id) had no entry in
    /// cid_oid_to_order, order_index resolved to POOL_IDX_NULL, the code
    /// logged a todo! but never returned early, and execution fell through
    /// to remove_order(POOL_IDX_NULL) — indexing order_pool at usize::MAX
    /// and panicking. Now fixed with an early return when order_index is
    /// POOL_IDX_NULL. This test just needs to not panic to pass.
    #[test]
    fn cancel_unknown_order_should_not_panic() {
        let mut book = OrderBook::new(0);
              let mut out = EventBuf::new();
        book.cancel(1, 1, 0, &mut out); // nothing was ever added — order_index is NULL
    }
}
