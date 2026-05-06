//! 01 — THE PROBLEM
//!
//! `#[actix_web::main]` runs a *current-thread* Tokio runtime. Tasks spawned
//! with `tokio::spawn` (e.g. our worker) share the same OS thread as the sync
//! loop. The sync loop is an `async fn` but its body is synchronous diesel
//! calls; `tx.send(...).await` returns Ready immediately whenever the mpsc
//! channel has room, so the loop never actually yields to the scheduler. The
//! worker is "ready" but never gets a turn until the sync loop finishes.
//!
//! Run: `cargo run --bin 01_problem`
//!
//! Expected output: worker receives 0 (or a tiny number of) triggers DURING
//! the sync; everything that did get queued is drained at the very end when
//! the sender closes. This demonstrates the runtime starvation bug.

use runtime_blocking_demo::*;
use tokio::sync::mpsc;

#[actix_web::main]
async fn main() {
    let (tx, rx) = mpsc::channel::<SubscriptionTrigger>(CHANNEL_BUFFER);

    // Worker on the same current-thread runtime.
    let worker_handle = tokio::spawn(worker(rx));

    // "Sync" task — synchronous diesel work in an async fn. Hogs the thread.
    let mut sent = 0;
    let mut conn = open_db();
    println!("01_problem: starting sync loop on current-thread runtime");
    for id in 0..TOTAL_RECORDS {
        integrate_one(&mut conn, id);
        if (id + 1) % PROGRESS_INTERVAL == 0 {
            // Send is async but never yields when the channel has room — see
            // tokio::sync::mpsc::Sender::send. We're still hogging the thread.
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
    drop(tx); // close channel so worker exits
    flush_pause().await;
    let received = worker_handle.await.unwrap();
    summarise("01_problem", sent, received);
}
