//! 02 — BAND-AID: yield_now()
//!
//! Same setup as 01 but we sprinkle `tokio::task::yield_now().await` after
//! every send. That explicitly returns Pending once, giving the runtime a
//! chance to poll the worker future. The worker drains in real time.
//!
//! Run: `cargo run --bin 02_yield_now`
//!
//! Why it's a band-aid:
//!   * Has to be remembered at every hot loop that talks to a non-blocking
//!     async primitive.
//!   * Doesn't fix the underlying issue: synchronous DB work running on the
//!     runtime thread. It just buys the worker periodic CPU.
//!   * If the heavy work calls something that DOES block (e.g. a long
//!     transaction) you're back to the same problem.

use runtime_blocking_demo::*;
use tokio::sync::mpsc;

#[actix_web::main]
async fn main() {
    let (tx, rx) = mpsc::channel::<SubscriptionTrigger>(CHANNEL_BUFFER);
    let worker_handle = tokio::spawn(worker(rx));

    let mut sent = 0;
    let mut conn = open_db();
    println!("02_yield_now: yielding explicitly after every send");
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
            // The actual fix in this variant — give the scheduler a turn.
            tokio::task::yield_now().await;
        }
    }
    drop(tx);
    flush_pause().await;
    let received = worker_handle.await.unwrap();
    summarise("02_yield_now", sent, received);
}
