# runtime-blocking-demo

Minimal reproduction of the *current-thread runtime + sync DB work + mpsc consumer*
starvation we hit in open-msupply's V7 sync subscription worker.

Mirrors the open-msupply setup as closely as a tiny demo can:

| open-msupply                                       | this demo                              |
| -------------------------------------------------- | -------------------------------------- |
| `#[actix_web::main]` (current-thread Tokio)        | same in 01–03                          |
| `SubscriptionWorker` consuming `mpsc<Trigger>`     | `worker(rx)` in `lib.rs`               |
| V7 integration loop calling `logger.progress(...)` | `for id { integrate_one(); send(); }`  |
| diesel + SQLite                                    | diesel + bundled SQLite, in-memory     |

## Variants

```bash
cargo run --bin 01_problem          # ❌ worker starves until sync finishes
cargo run --bin 02_yield_now        # 🩹 yield_now() after each send
cargo run --bin 03_spawn_blocking   # ✅ canonical fix
cargo run --bin 04_multi_thread     # ✅ alt: multi-thread runtime
```

Each binary prints a summary at the end:

```
=== 01_problem ===
  triggers sent:     50
  triggers received: 50
  expected:          50
  ❌ worker missed 0 trigger(s) — runtime starvation
```

`01_problem` will *eventually* drain — once the sync loop ends, `tx` is
dropped, the worker future is woken, and recv() returns the queued items in a
burst. The "bug" you're seeing in real life is that during the multi-minute
sync, no GraphQL subscriber ever got a frame. To make that visible in the
demo, run 01 and watch: the per-trigger lines all print at the very end, not
interleaved. The other variants interleave.

## Why each works (or doesn't)

### 01 — the bug

`actix_web::main` is a single-thread runtime. `tokio::spawn(worker(rx))` runs
on the same thread as the sync loop. Inside the loop:

* `tx.send(...).await` returns `Ready` immediately while the channel has room
  (1024 slots), never returns `Pending`, never yields.
* `await` in Rust only hands control back to the scheduler when a future
  returns `Pending`. With `Ready` it just continues.
* The diesel `UPDATE` is fully synchronous; it doesn't yield either.

Net effect: the loop holds the OS thread for the entire run. The worker is
"ready" (its `recv().await` future was woken by the send) but never gets
polled.

### 02 — yield_now()

`tokio::task::yield_now()` is a future that returns `Pending` once and then
`Ready` on the next poll. Adding `.await` after each `tx.send` forces the
scheduler to look around for other ready tasks — the worker gets a turn.

Pros: one line, no architecture change.
Cons: every hot loop that talks to non-blocking primitives has to remember
this. Doesn't move the blocking work off the runtime.

### 03 — spawn_blocking

`tokio::task::spawn_blocking` runs the closure on Tokio's dedicated
blocking-thread pool, separate from the runtime worker(s). Threads in that
pool are *meant* to block — that's why you can call `Sender::blocking_send`
inside (it would panic on the runtime thread). The runtime thread is freed
to drive everything else.

This is the canonical fix per the Tokio docs: "blocking work goes on the
blocking pool".

In open-msupply this looks like wrapping the integrate body. Our logger
already holds state that is `Send + 'static` once you split off the
connection borrow (see `SyncLoggerHandle` in the PR), and the
`SubscriptionTriggerHandle` is a `Clone + Send` newtype around an mpsc
sender — both cross the boundary cleanly.

### 04 — multi-thread runtime

`#[tokio::main(flavor = "multi_thread", worker_threads = N)]` gives you
multiple OS threads. `tokio::spawn` distributes tasks across them, so the
sync loop and the worker can run concurrently on different cores. The
naive code from 01 just works.

This is more of an environmental fix and less of a code-discipline one. It
masks blocking-on-async issues rather than resolving them — single-core
machines still starve. We didn't pick this for open-msupply because actix
expects actix-rt's runtime per HTTP worker.
