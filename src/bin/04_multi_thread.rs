//! 04 — ALTERNATIVE: multi-threaded Tokio runtime
//!
//! Drop `actix_web::main` (single-thread current-thread runtime) for
//! `#[tokio::main(flavor = "multi_thread")]`. Now `tokio::spawn` gets
//! distributed across worker threads, so the worker task naturally runs on
//! a different OS thread from the heavy sync loop. No starvation.
//!
//! Run: `cargo run --bin 04_multi_thread`
//!
//! Why it's not the default fix in our project:
//!   * `actix-web` requires the `actix-rt` runtime for its `HttpServer`.
//!     You can run actix on top of a multi-thread tokio runtime, but it
//!     requires manual setup and the HTTP workers no longer get the
//!     `LocalSet`-style guarantees actix-rt provides.
//!   * Doesn't fix the underlying mistake of running blocking code in
//!     async — it just hides it on a multi-core machine. Single-core CI
//!     can still expose the same starvation under load.
//!
//! That said: if you don't need actix-rt's per-worker isolation,
//! multi-threaded + spawn_blocking is the most ergonomic combination.

use runtime_blocking_demo::*;
use tokio::sync::mpsc;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let (tx, rx) = mpsc::channel::<SubscriptionTrigger>(CHANNEL_BUFFER);
    let worker_handle = tokio::spawn(worker(rx));

    let mut sent = 0;
    let mut conn = open_db();
    println!("04_multi_thread: same naive code as 01 but on multi-thread runtime");
    for id in 0..TOTAL_RECORDS {
        integrate_one(&mut conn, id);
        if (id + 1) % PROGRESS_INTERVAL == 0 {
            tx.send(SubscriptionTrigger {
                step: "integrate",
                done: id + 1,
                total: TOTAL_RECORDS,
            })
            .await
            .unwrap();
            sent += 1;
            log_send(sent, id + 1);
        }
    }
    drop(tx);
    flush_pause().await;
    let received = worker_handle.await.unwrap();
    summarise("04_multi_thread", sent, received);
}
