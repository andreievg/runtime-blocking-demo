//! Shared scaffolding used by every variant binary in this crate.
//!
//! The binaries all do the same thing:
//!   1. Spawn a "subscription worker" that reads `SubscriptionTrigger`s from
//!      an mpsc channel and prints them.
//!   2. Run a "sync" task that does heavy SYNCHRONOUS diesel work in a tight
//!      loop and pushes a trigger after every batch.
//!   3. Watch whether the worker actually keeps up.
//!
//! This mirrors the open-msupply pattern:
//!   * `SubscriptionWorker` <-> open-msupply's worker that fans triggers out
//!     to GraphQL subscribers.
//!   * `run_sync_loop` <-> the V7 integration loop calling `logger.progress`
//!     after every PROGRESS_INTERVAL records.
//!
//! Each binary differs only in HOW it sends/runs the work — see the README.

use diesel::connection::SimpleConnection;
use diesel::prelude::*;
use diesel::sqlite::SqliteConnection;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

static START: OnceLock<Instant> = OnceLock::new();

/// Milliseconds since the demo started — printed alongside every event so
/// that 01 (all worker lines clustered at end) is visually distinct from
/// 02/03/04 (worker lines interleaved with the sync loop).
pub fn elapsed_ms() -> u128 {
    START.get_or_init(Instant::now).elapsed().as_millis()
}

pub const TOTAL_RECORDS: i64 = 50_000;
pub const PROGRESS_INTERVAL: i64 = 1_000;
pub const CHANNEL_BUFFER: usize = 1024;

#[derive(Debug, Clone)]
pub struct SubscriptionTrigger {
    pub step: &'static str,
    pub done: i64,
    pub total: i64,
}

/// Open an in-memory SQLite database, create a `widget` table and pre-fill it
/// with `TOTAL_RECORDS` rows so each "integrate one record" iteration has real
/// blocking work to do.
pub fn open_db() -> SqliteConnection {
    let mut conn = SqliteConnection::establish(":memory:").expect("open sqlite");
    conn.batch_execute(
        "CREATE TABLE widget (id INTEGER PRIMARY KEY, value TEXT NOT NULL);",
    )
    .expect("create table");
    let mut stmt = String::from("INSERT INTO widget (id, value) VALUES ");
    for i in 0..TOTAL_RECORDS {
        if i > 0 {
            stmt.push(',');
        }
        stmt.push_str(&format!("({i}, 'r{i}')"));
    }
    stmt.push(';');
    conn.batch_execute(&stmt).expect("seed data");
    conn
}

/// Pretend "integrate one record" — a tiny but synchronous SQLite write.
/// Realistic enough to keep the runtime thread busy; SQLite calls cannot be
/// `await`-ed away.
pub fn integrate_one(conn: &mut SqliteConnection, id: i64) {
    diesel::sql_query(format!("UPDATE widget SET value = 'integrated' WHERE id = {id}"))
        .execute(conn)
        .expect("update");
}

/// Drives the worker loop. Prints every trigger received with a timestamp so
/// you can SEE whether the worker is keeping up with the sender. In 01 all
/// worker lines bunch up at the end (high ms numbers); in the fixes they
/// interleave.
pub async fn worker(mut rx: mpsc::Receiver<SubscriptionTrigger>) -> usize {
    let mut count = 0;
    while let Some(trigger) = rx.recv().await {
        count += 1;
        if count % 10 == 0 || trigger.done == trigger.total {
            println!(
                "[{:>5}ms] worker received #{count}: {} {}/{}",
                elapsed_ms(),
                trigger.step,
                trigger.done,
                trigger.total
            );
        }
    }
    println!(
        "[{:>5}ms] worker finished — received {count} triggers",
        elapsed_ms()
    );
    count
}

/// Print "[{ms}] sync sent #N" for every Nth trigger so the sender side has
/// a comparable visible trace.
pub fn log_send(n: usize, done: i64) {
    if n % 10 == 0 {
        println!("[{:>5}ms] sync     sent #{n}: integrate {done}/{TOTAL_RECORDS}", elapsed_ms());
    }
}

/// Print a summary of how the demo went so it's obvious from terminal output
/// which variant exhibits the bug and which doesn't.
pub fn summarise(label: &str, sent: usize, received: usize) {
    let expected = (TOTAL_RECORDS / PROGRESS_INTERVAL) as usize;
    println!();
    println!("=== {label} ===");
    println!("  triggers sent:     {sent}");
    println!("  triggers received: {received}");
    println!("  expected:          {expected}");
    if received < sent {
        println!(
            "  ❌ worker missed {} trigger(s) — runtime starvation",
            sent - received
        );
    } else {
        println!("  ✅ worker drained all triggers");
    }
}

/// Pause briefly so output lines are flushed and ordering is easier to read in
/// the terminal — purely cosmetic.
pub async fn flush_pause() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}
