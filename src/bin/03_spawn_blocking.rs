//! 03 — PROPER FIX: tokio::task::spawn_blocking
//!
//! Synchronous diesel calls block whatever thread they run on — that's a
//! fact of SQLite. The Tokio-blessed way to host such work is to put it on
//! the dedicated blocking thread pool via `spawn_blocking`. The runtime
//! thread is then free to drive the worker, the GraphQL stream, HTTP
//! handlers, etc.
//!
//! Inside `spawn_blocking` you can't `.await` — there's no async executor —
//! so the channel send becomes `Sender::blocking_send`, which blocks the
//! blocking-pool thread until the channel has room. That's correct: those
//! threads are explicitly for blocking.
//!
//! Run: `cargo run --bin 03_spawn_blocking`
//!
//! Trade-offs:
//!   * Requires the `Send + 'static` boundary — anything captured into the
//!     closure must satisfy that. In open-msupply we expressed this with the
//!     SyncLoggerHandle (state without the connection) crossing the boundary,
//!     a fresh connection acquired on the blocking side.
//!   * Lots of changes for a deep call stack — but it matches the underlying
//!     reality and removes the need for yield_now sprinkles forever.

use runtime_blocking_demo::*;
use tokio::sync::mpsc;

#[actix_web::main]
async fn main() {
    let (tx, rx) = mpsc::channel::<SubscriptionTrigger>(CHANNEL_BUFFER);
    let worker_handle = tokio::spawn(worker(rx));

    println!("03_spawn_blocking: heavy work on blocking thread pool");
    let blocking_handle = tokio::task::spawn_blocking(move || -> usize {
        let mut conn = open_db();
        let mut sent = 0;
        for id in 0..TOTAL_RECORDS {
            integrate_one(&mut conn, id);
            if (id + 1) % PROGRESS_INTERVAL == 0 {
                // SAFE here because we are NOT in an async context — we're
                // on a blocking-pool thread. Panics would happen if we tried
                // to call this from inside an async fn.
                tx.blocking_send(SubscriptionTrigger {
                    step: "integrate",
                    done: id + 1,
                    total: TOTAL_RECORDS,
                })
                .unwrap();
                sent += 1;
                log_send(sent, id + 1);
            }
        }
        // tx dropped at end of closure — channel closes, worker exits.
        sent
    });

    let sent = blocking_handle.await.unwrap();
    flush_pause().await;
    let received = worker_handle.await.unwrap();
    summarise("03_spawn_blocking", sent, received);
}
