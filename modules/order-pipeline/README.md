# Order Pipeline — Row-by-row reservations vs. batched reservations in PostgreSQL

- Category — Database · Order & Fulfillment
- Entry type — Showcase module
- Reference run — [results/reference/full-2026-12-05.md](results/reference/full-2026-12-05.md) (raw data in the matching `.json`)

An order service must not sell stock it does not have, and it must not confirm an order it has not stored. The usual code keeps both promises with a loop: open a transaction, reserve each line with its own `UPDATE` and `INSERT`, commit, answer the client. This module measures what that loop costs, and what the same promises cost when the work reaches the database in fewer, larger pieces.

## Measure

- **Baseline** — `reserve.RowByRow`. One transaction per order. For each line, in SKU order, one `UPDATE stock … WHERE available >= qty` and one `INSERT` into `reservation`, then one `INSERT` into `orders` and `COMMIT`. An order with four lines needs 11 round trips; the workload averages 12. Statements are prepared once per connection, and lines are locked in SKU order so concurrent orders cannot deadlock. This is the loop most order code starts with, written carefully.
- **Contract** — An order is accepted only if every line can be reserved. Then the stock is reduced, one reservation row per line and one order row are written, and the transaction is committed (`synchronous_commit = on`) before the client hears "accepted". Otherwise the order is rejected and nothing changes. Stock never goes below zero; a `CHECK` constraint enforces it. An order with no lines, a SKU twice or a quantity below one is refused by every design before anything is written, and so is an order ID that is already stored.
- **After every run** — Every SKU still has its stock row, and its starting stock equals available stock plus reserved quantity. The order table holds exactly the orders the clients were told were accepted, each with exactly its own lines. Every decision matches the workload: an order is rejected if and only if it contains an out-of-stock SKU.
- **Workload** — 10,000 SKUs; ten start with zero stock, the others with more than any run can use. Each order is derived from its ID: 1 to 8 lines with distinct SKUs spread over the catalog, 1 to 3 units each. About 0.4% of orders contain an out-of-stock SKU and must be rejected.
  - *Saturated*: 64 concurrent clients, each sending its next order as soon as the previous one is decided (closed loop), for 10 seconds.
  - *Open load*: 100, 1,000 and 2,000 orders per second on a fixed schedule (open loop), for 10 seconds. Both designs face the same load, and latency is measured from the scheduled arrival.
- **Environment** — 2-vCPU cloud VM, Intel Xeon @ 2.10 GHz, Linux 6.18, ext4. PostgreSQL 16.15 with default settings on the same machine (`synchronous_commit = on`, `fsync = on`, `wal_sync_method = fdatasync`, `shared_buffers = 128MB`). A probe of 300 one-row commits measured p50 184 µs and p99 591 µs. Go 1.24.7, driver `github.com/lib/pq` 1.12.3.
- **Benchmark** — `make bench MODULE=order-pipeline PROFILE=full`, about 25 minutes. Each comparison runs 7 pairs, the order inside each pair alternating; the pool and writer sweeps run each setting three times. Before every run the tables are reset to the same stock, vacuumed and analyzed, and autovacuum stays off for them, so a vacuum cannot land in one design's measurement. Every connection then runs eight warm-up orders in a transaction that is rolled back, past the five custom plans of `plan_cache_mode = auto`. After a `CHECKPOINT` the measurement window opens; it closes with the last answer. WAL bytes come from the WAL insert position at both ends of the window, WAL syncs from the server's counter after the run's server sessions have exited, page images and row-lock records from `pg_walinspect`. CPU time is split into the benchmark process, the run's server processes and the rest, without steal (at most 1.8% in any run). `pg_stat_activity` is sampled every 20 ms. For every metric, the report gives the median of the changes within the pairs, their range, and in how many pairs the remodel was better.
- **Bottleneck** — The baseline is CPU-bound: it keeps 1.84 of the machine's two CPUs busy. Per 1,000 orders, the server sessions use 448 ms of CPU and the benchmark process 158 ms, spread over twelve statements per order. Of the 64 server sessions, on average 0.45 are executing a statement; 49.9 hold an open transaction and wait for their client's next statement, and 2.33 wait for a row lock that one of those transactions holds. Commits are not the limit: concurrent commits already share WAL flushes, so 1,000 commits needed 495 WAL syncs.

## Remodel

### Step 1 · one call per order

- **Change** — The loop moves into the database. `reserve_order(order_id, skus[], qtys[])` (PL/pgSQL, in [`reserve/schema.sql`](reserve/schema.sql)) locks the order's stock rows in SKU order with `SELECT … FOR UPDATE`, decides from the rows it has locked, and writes the reservation rows and the order row with three set-based statements. The client sends one statement per order; autocommit ends it with one commit.
- **What it removes** — 11 of 12 round trips per order.
- **What it shows** — Now commits are the limit: on average 35.5 of the 64 server sessions wait for a WAL write or sync.

### Step 2 · batched

- **Change** — One writer owns one connection. It blocks until the first order arrives, then takes every order that is already waiting (up to 256) and sends them in one call to `reserve_batch`. The function locks every SKU of the batch in SKU order and keeps the stock that the locked rows hold. From those rows it rejects the orders that cannot be served even on their own, and, if the rest fit together on every SKU, accepts them all with one `UPDATE`, one `INSERT` into `reservation` and one `INSERT` into `orders`. If stock is too scarce for that, it decides order by order in arrival order, exactly like `reserve_order`. Only after the transaction has committed does the writer answer each order. It never waits for more orders, so a lone order is reserved at once.
- **What it removes** — Commits and statements. At saturation, 32 orders share one round trip, one transaction and one WAL sync, and the writes that `reserve_order` runs for every order become three writes for the whole batch.
- **When a batch call fails** — If the server refuses the call, for example because an order ID is already stored, the call was rolled back and nothing of it was written. The writer then reserves the orders one by one, and the bad order fails alone. If the connection breaks instead, the batch may or may not have been committed, and sending it again could reserve the same orders twice. The writer opens a new connection, ends the old server session and waits until its process has exited, so the batch is now committed or rolled back for good. Then it asks `reserve_order` again for each order, in resume mode: the function takes the order's row locks first, answers "accepted" for an order that is already stored without writing it again, and decides the others. An order gets `ErrOutcomeUnknown` only if the server cannot be reached. Row by row and one call return the driver's error when their connection breaks; as with any database client, only a lookup by order ID then tells whether the order was stored.

### Equivalence

The tests run every design, and the batched design with four writers, against the same contract: accepted orders write everything; rejected orders leave no trace; an unknown SKU rejects; malformed orders and repeated order IDs are refused everywhere, and the SQL functions refuse NULLs when called directly; a malformed order fails without taking others along; nothing is oversold when 64 clients race for scarce stock; an accepted order is visible to another connection at once. A connection that breaks before or after the server commits a batch is resolved without reserving anything twice, and a retry waits for an attempt that still holds the order's locks. `reserve_batch` is checked against `reserve_order` on 300 random batches, with plenty of stock and with scarce stock: every accept flag, the whole stock table, and every order and reservation row with all its columns must match. Every benchmark run repeats the database check above.

## Prove

### Both steps · saturated, 64 concurrent clients

| Metric | Row by row | Batched | Change | Better |
| --- | ---: | ---: | ---: | ---: |
| Orders decided per second | 2,947 (2,781–3,110) | 10,960 (10,076–12,288) | 3.9× (3.4× to 4.1×) | 7/7 |
| Latency p50 | 19.21 ms (18.31 ms–20.56 ms) | 5.70 ms (4.99 ms–6.23 ms) | −72% (−74% to −68%) | 7/7 |
| Latency p99 | 61.35 ms (55.80 ms–64.46 ms) | 9.32 ms (8.67 ms–13.05 ms) | −84% (−86% to −80%) | 7/7 |
| Round trips per order | 12.0 (12.0–12.0) | 0.03 (0.03–0.03) | −99.74% (−99.74% to −99.74%) | 7/7 |
| Transactions per 1,000 orders | 1,000 | 31.2 (31.1–31.2) | −97% (−97% to −97%) | 7/7 |
| WAL syncs per 1,000 orders | 495 (485–499) | 31.5 (31.5–31.5) | −94% (−94% to −93%) | 7/7 |
| WAL bytes per order | 1,335 (1,333–1,342) | 1,503 (1,495–1,508) | +12% (+12% to +13%) | 0/7 |
| … of which page images | 21 (20–22) | 5 (5–6) | −74% (−77% to −73%) | 7/7 |
| Row-lock records per order | 0.36 (0.35–0.38) | 4.7 (4.7–4.7) | 12.9× (12.4× to 13.5×) | 0/7 |
| Machine CPU time per 1,000 orders | 624 ms (598 ms–680 ms) | 89.5 ms (79.5 ms–100 ms) | −86% (−87% to −84%) | 7/7 |
| … of which the benchmark process | 158 ms (151 ms–172 ms) | 10.1 ms (9.39 ms–10.6 ms) | −94% (−94% to −93%) | 7/7 |
| … of which the server sessions | 448 ms (427 ms–486 ms) | 70.8 ms (62.1 ms–74.7 ms) | −85% (−86% to −84%) | 7/7 |

Median of 7 paired runs, with the range across runs in brackets. Change is the median of the seven changes within the pairs, with their range; Better counts the pairs in which the batched design won. Every run was verified against the database.

Where the server's time went (average number of server sessions in each state, median across runs):

| What the server sessions were doing | Row by row | Batched |
| --- | ---: | ---: |
| Server sessions | 64 | 1 |
| Running (on a CPU or waiting for one) | 0.45 | 0.65 |
| In a transaction, waiting for the client | 49.9 | 0 |
| Waiting for a WAL write or sync | 3.42 | 0.19 |
| Waiting for a row lock | 2.33 | 0 |
| Waiting for something else | 0.88 | 0.01 |
| Idle, between orders | 6.77 | 0.15 |

The single batched session is busy 85% of the time: 65% running, 19% waiting for its WAL sync. It used 0.76 CPUs; the whole machine 0.99 of its two.

### Step 1 · one call per order · saturated

| Metric | Row by row | One call | Change | Better |
| --- | ---: | ---: | ---: | ---: |
| Orders decided per second | 3,190 (3,080–3,269) | 5,238 (5,176–5,421) | 1.6× (1.6× to 1.7×) | 7/7 |
| Latency p99 | 54.92 ms (53.29 ms–58.56 ms) | 30.18 ms (28.50 ms–31.39 ms) | −46% (−49% to −41%) | 7/7 |
| Round trips per order | 12.0 (12.0–12.0) | 1.0 | −92% (−92% to −92%) | 7/7 |
| WAL syncs per 1,000 orders | 507 (506–509) | 67.2 (64.3–75.2) | −87% (−87% to −85%) | 7/7 |
| WAL bytes per order | 1,332 (1,328–1,345) | 1,534 (1,532–1,539) | +15% (+14% to +16%) | 0/7 |
| Row-lock records per order | 0.34 (0.33–0.39) | 4.7 (4.7–4.7) | 13.9× (12.0× to 14.3×) | 0/7 |
| Machine CPU time per 1,000 orders | 581 ms (562 ms–601 ms) | 348 ms (343 ms–351 ms) | −40% (−42% to −38%) | 7/7 |

### Step 2 · batched · saturated

| Metric | One call | Batched | Change | Better |
| --- | ---: | ---: | ---: | ---: |
| Orders decided per second | 4,920 (4,587–5,299) | 11,833 (9,118–12,382) | 2.3× (2.0× to 2.5×) | 7/7 |
| Latency p99 | 31.69 ms (28.56 ms–35.00 ms) | 9.86 ms (7.94 ms–39.13 ms) | −70% (−75% to +17%) | 6/7 |
| Orders per transaction, mean | 1.0 | 32.1 (32.0–32.1) | 32.1× (32.0× to 32.1×) | – |
| WAL syncs per 1,000 orders | 77.0 (63.3–77.9) | 31.5 (31.5–31.6) | −59% (−60% to −50%) | 7/7 |
| WAL bytes per order | 1,538 (1,535–1,540) | 1,498 (1,496–1,516) | −3% (−3% to −2%) | 7/7 |
| Machine CPU time per 1,000 orders | 368 ms (351 ms–389 ms) | 82.3 ms (78.4 ms–89.6 ms) | −77% (−79% to −76%) | 7/7 |

### Same load for both · open load

| Open load | Row by row | Batched | Change | Better |
| --- | ---: | ---: | ---: | ---: |
| 100 orders/s · latency p50 | 2.52 ms (2.25 ms–2.72 ms) | 1.92 ms (1.74 ms–2.20 ms) | −23% (−26% to −19%) | 7/7 |
| 100 orders/s · latency p99 | 9.80 ms (4.69 ms–100.21 ms) | 3.15 ms (2.86 ms–34.07 ms) | −69% (−96% to +556%) | 6/7 |
| 1,000 orders/s · latency p50 | 1.68 ms (1.53 ms–1.83 ms) | 1.64 ms (1.47 ms–1.80 ms) | −4% (−11% to +6%) | 5/7 |
| 1,000 orders/s · latency p99 | 4.85 ms (3.72 ms–22.11 ms) | 4.22 ms (3.68 ms–5.73 ms) | −16% (−83% to +33%) | 4/7 |
| 1,000 orders/s · machine CPU per 1,000 orders | 1,035 ms (771 ms–1,119 ms) | 797 ms (714 ms–847 ms) | −23% (−32% to +3%) | 5/7 |
| 2,000 orders/s · latency p50 | 2.01 ms (1.81 ms–2.45 ms) | 2.21 ms (1.99 ms–2.31 ms) | +9% (−6% to +13%) | 3/7 |
| 2,000 orders/s · latency p99 | 55.64 ms (15.15 ms–88.71 ms) | 13.73 ms (4.72 ms–73.80 ms) | −69% (−91% to +65%) | 6/7 |
| 2,000 orders/s · machine CPU per 1,000 orders | 751 ms (731 ms–796 ms) | 408 ms (390 ms–442 ms) | −45% (−48% to −44%) | 7/7 |

At 100 orders per second every order still gets its own transaction, and the batched design answers 23% faster at the median in every pair, because one call replaces twelve round trips. At 1,000 orders per second the medians are about the same. At 2,000 orders per second the batched median is 9% higher (worse in 4 of 7 pairs): the writer is busy 72% of the time at that rate, so most orders wait for the batch in progress before theirs starts. The batched design still uses 45% less CPU per order there. At these rates the p99 swings with occasional stalls on this VM, in both designs; the ranges show by how much.

### Is the baseline tuned? · pool sizes, saturated

| Setting | Orders decided per second | Latency p99 | Machine CPU per 1,000 orders | In a transaction, waiting for the client | Waiting for a row lock |
| --- | ---: | ---: | ---: | ---: | ---: |
| row-by-row, pool 8 | 2,684 (2,316–2,693) | 107.95 ms | 639 ms | 5.21 | 0.03 |
| row-by-row, pool 16 | 2,900 (2,561–2,984) | 84.99 ms | 597 ms | 11.7 | 0.14 |
| row-by-row, pool 32 | 2,798 (2,324–2,949) | 67.28 ms | 648 ms | 24.8 | 0.57 |
| row-by-row, pool 64 | 2,914 (2,774–2,929) | 63.18 ms | 642 ms | 50.1 | 2.30 |
| one-call, pool 8 | 3,170 (3,098–3,206) | 85.02 ms | 517 ms | 0 | 0.03 |
| one-call, pool 16 | 3,730 (3,623–4,017) | 65.75 ms | 449 ms | 0 | 0.15 |
| one-call, pool 32 | 4,483 (4,287–4,506) | 42.12 ms | 395 ms | 0 | 0.57 |
| one-call, pool 64 | 4,594 (4,403–4,614) | 33.69 ms | 401 ms | 0 | 2.19 |

Median of three runs per setting, range for throughput. The baseline is not held back by its pool: with fewer connections it holds fewer row locks and waits less for them, but it decides no more orders per second. One call gains from every extra connection, because more sessions share each WAL flush.

### One writer or more? · saturated

| Setting | Orders decided per second | Latency p99 | Machine CPU per 1,000 orders | Server sessions busy, CPUs | Waiting for a row lock |
| --- | ---: | ---: | ---: | ---: | ---: |
| batched | 10,851 (10,533–11,172) | 9.78 ms | 88.9 ms | 0.78 | 0 |
| batched, 2 writers | 14,132 (13,819–15,965) | 8.43 ms | 96.3 ms | 1.17 | 0.33 |
| batched, 4 writers | 12,739 (11,404–13,348) | 10.78 ms | 118 ms | 1.28 | 0.56 |

Median of three runs per setting. A second writer decides 1.30 times as many orders: while one writer waits for its WAL sync, the other works. The writers do wait for each other's row locks, on average 0.33 sessions with two writers and 0.56 with four, and four writers are slower than two. The price of a second writer: orders in different batches are no longer decided strictly in arrival order, so when stock runs short, a later order can win. The module keeps one writer as the default.

### Limits

- **One writer is one queue.** It decides in arrival order, and it sets the ceiling: one server session, busy 85% of the time at saturation. Two writers lift the ceiling by 1.30× at the price of strict arrival order (measured above). Under open load, every order that arrives while the writer is busy waits for the batch in progress.
- **Round trips are cheap on this machine.** Client and server share one VM, so a round trip costs microseconds. Over a network every round trip adds the network latency, so the baseline would get slower. Not measured here.
- **Explicit row locks cost WAL.** `reserve_order` and `reserve_batch` lock rows with `SELECT … FOR UPDATE` before they change them, and PostgreSQL logs each lock: 4.7 lock records per order, 54 bytes each without a page image. Row by row writes 0.36 per order without asking for any, because PostgreSQL also logs a lock for some updates, for example when an update moves a row to another page. The 4.3 extra lock records per order add 234 bytes; fewer commit records (−33 bytes) and fewer page images (−15 bytes) offset part of that. Net, with all other records: +12% WAL per order (1,335 → 1,503 bytes).
- **Scarce stock takes the slow path.** When a batch does not fit, `reserve_batch` falls back to deciding order by order. The tests cover that path; the benchmark, with plenty of stock, does not measure it, nor lock waits on a few hot SKUs. A flash sale on a few SKUs is the next scenario to add.
- **Pipelining is not tried.** A driver that pipelines (such as pgx) could send the baseline's statements without waiting for each reply, which removes round trips without moving logic into the database. Not measured here.
- **The logic lives in the database.** Steps 1 and 2 put the reservation rules into PL/pgSQL. That needs its own deployment, versioning and tests. Here the Go tests check the functions directly.
- **Not covered yet.** Idempotent retries by the caller (an order ID that is already stored is an error), an outbox for the shipping order, and several warehouses.

## Run it yourself

You need PostgreSQL 14 or later and a role that may create a schema; `pg_walinspect` (PostgreSQL 15 or later, superuser) is used when available. In GitHub Codespaces, PostgreSQL is installed and started for you. Elsewhere, for example:

```bash
docker run -d --name pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
export PGURL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
```

Then, from the repository root:

```bash
make verify MODULE=order-pipeline                 # tests plus a short checked run
make bench  MODULE=order-pipeline PROFILE=quick   # about two minutes
make bench  MODULE=order-pipeline PROFILE=full    # about 25 minutes, as in the reference run
```

The benchmark works in its own schema, `make_it_fast_order_pipeline`, which it creates at the start and drops at the end. It warns when commits are not synced (`synchronous_commit` or `fsync` off), because then no design keeps the contract. Server-session CPU is measured only when the server runs on the same machine. Results go to `results/runs/`: a JSON file with every run and a Markdown summary. `go run ./cmd/bench -summarize FILE.json` prints the summary of an earlier run again. Share the summary with the *Report a benchmark replay* issue template.

## Code

- [`reserve/schema.sql`](reserve/schema.sql) — tables, `reserve_order` and `reserve_batch`
- [`reserve/reserver.go`](reserve/reserver.go) — the contract, the row-by-row baseline and the one-call design
- [`reserve/batched.go`](reserve/batched.go) — the batching writers and what they do when a call fails
- [`reserve/schema.go`](reserve/schema.go) — setup, reset and the database check after every run
- [`reserve/workload.go`](reserve/workload.go) — catalog and orders, derived from their IDs
- [`reserve/reserve_test.go`](reserve/reserve_test.go) — contract tests
- [`cmd/bench`](cmd/bench) — load generator, measurement window, CPU and activity sampling, report

## AI assistance

Code, tests and text were drafted with Claude (Anthropic). The module design follows a research brief from ChatGPT, which also reviewed the module before it was merged; its ten findings and what changed are listed in pull request #11. The numbers come only from the benchmark in this module, and every run is verified against the database.
