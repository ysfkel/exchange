
use common::queue::{QueueConsumer,QueueProducer, RingBufferConsumer, RingBufferProducer};
use common::thread_handle::ThreadHandle;
use common::traits::ThreadHandler;
use common::types::{AcceptedOrder, ME_MAX_TICKERS, MEClientResponse, MEMarketUpdate, TickerId};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::info;

use crate::engine::event::{EngineEvent, EventBuf};
use crate::engine::orderbook::OrderBook;
use crate::types::EngineRequest;

pub struct MatchingEngine {
    /// One order book per instrument (the book's OrderBookHashMap, an
    /// std::array<MEOrderBook*, ME_MAX_TICKERS>).
    ticker_order_book: Vec<OrderBook>,
    incoming_requests: RingBufferConsumer<EngineRequest>,
    /// Outbound, across the thread boundary. One producer each — the engine
    /// thread is the sole writer, so SPSC is correct.
    client_responses: RingBufferProducer<MEClientResponse>,
    market_updates: RingBufferProducer<MEMarketUpdate>,
    /// In-process scratch. Refilled and drained once per order. Shared by all
    /// books — safe because the engine is single-threaded and handles one order
    /// at a time, and `&mut` makes concurrent use impossible at compile time.
    out: EventBuf,
    run: Arc<AtomicBool>,
}

impl MatchingEngine {
    pub fn new(incoming_requests: RingBufferConsumer<EngineRequest>,
        client_responses: RingBufferProducer<MEClientResponse>,
        market_updates: RingBufferProducer<MEMarketUpdate>,
    ) -> Self {
        let ticker_order_book = (0..ME_MAX_TICKERS as TickerId)
            .map(|ticker_id| OrderBook::new(ticker_id))
            .collect();

        Self {
            ticker_order_book,
            incoming_requests,
            client_responses,
            market_updates,
            out: EventBuf::new(),
            run: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn process_order(&mut self, req: EngineRequest) {

        // Destructure to get DISJOINT borrows. `&mut self.ticker_order_book[i]`
        // plus `&mut self.out` is two mutable borrows of `self` and won't
        // compile; splitting the struct first gives the borrow checker two
        // independent fields.

        let MatchingEngine {ticker_order_book, out, .. } = self;
        match req {
            EngineRequest::NewOrder(AcceptedOrder {
                price,
                quantity,
                timestamp,
                client_order_id,
                market_order_id,
                client_id,
                ticker_id,
                side,
                order_type: _,
                ..
            }) => {
                info!(
                    "process_order ticker_id {} client_id {} market_order_id {}",
                    ticker_id, client_id, market_order_id
                );
                let book = &mut self.ticker_order_book[ticker_id as usize];
                book.add(client_id, client_order_id, ticker_id, side, price, quantity, out);
            }

            // Add this once EngineRequest gains the variant — OrderBook::cancel
            // is implemented and tested but currently unreachable, because
            // message_handler's `_ =>` arm silently drops MessageType::CancelOrder.
            //
            // EngineRequest::Cancel { client_id, order_id, ticker_id } => {
            //     let book = &mut ticker_order_book[ticker_id as usize];
            //     book.cancel(client_id, order_id, ticker_id, out);
            // }
        }
        self.publish();
    }

    pub fn run_loop(&mut self) {
        while self.run.load(Ordering::Acquire) {
            match self.incoming_requests.pop() {
                Ok(req) => self.process_order(req),
                Err(_) => std::hint::spin_loop(),
            }
        }
        // stop() called. Precondition (enforced by main's stop order):
        // the listener/producer is already stopped, so this terminates.
        while let Ok(req) = self.incoming_requests.pop() {
            self.process_order(req);
        }
    }

    /// Route the buffer to the two outbound streams.
    ///
    /// Ordering: events go out in emission order within each stream. Across
    /// streams there is no guarantee, and none is needed — private responses
    /// and public updates are consumed by different processes.
    #[inline]
    fn publish(&mut self) {
        for ev in self.out.iter() {
            match ev {
                EngineEvent::Client(r) => {
                    if self.client_responses.push(*r).is_err() {
                        // Backpressure. Silent drops are wrong for a trading
                        // system — the participant would never learn their
                        // order's fate. See the client_response rejection path.
                        tracing::error!("client response queue full; response dropped");
                    }
                }
                EngineEvent::Market(u) => {
                    if self.market_updates.push(*u).is_err() {
                        // A dropped market update corrupts every subscriber's
                        // book permanently — there is no retransmit. The
                        // snapshot feed is the only recovery path.
                        tracing::error!("market update queue full; update dropped");
                    }
                }
                EngineEvent::Invalid => debug_assert!(false, "Invalid event emitted"),
            }
        }
    }
}

impl ThreadHandler for MatchingEngine {
    fn start(mut self) -> ThreadHandle {
        self.run.store(true, Ordering::Release);
        let run = self.run.clone();
        let thread = std::thread::Builder::new()
            .name("matching-engine".into())
            .spawn(move || self.run_loop())
            .expect("failed to spawn matching-engine");
        ThreadHandle {
            run,
            thread: Some(thread),
        }
    }
}
