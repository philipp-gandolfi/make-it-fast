# Order Pipeline — Row-by-row reservations vs. batched reservations in PostgreSQL

- Category — Database · Order & Fulfillment
- Entry type — Showcase module
- Reference run — [results/reference/full-2026-12-05.md](results/reference/full-2026-12-05.md) (raw data in the matching `.json`)

An order service must not sell stock it does not have, and it must not confirm an order it has not stored. The usual code keeps both promises with a loop: open a transaction, reserve each line with its own `UPDATE` and `INSERT`, commit, answer the client. This module measures what that loop costs, and what the same promises cost when the work reaches the database in fewer, larger pieces.

## Measure

- **Baseline** — `reserve.RowByRow`. One transaction per order. For each line, in SKU order, one `UPDATE stock … WHERE available >= qty` and one `INSERT` into `reservation`, then one `INSERT` into `orders` and `COMMIT`. An order with four lines needs 11 round trips; the workload averages 12. Statements are prepared once per connection, and lines are locked in SKU order so concurrent orders cannot deadlock. This is the loop most order code starts with, written carefully.
- **Contract** — An order is accepted only if every line can be reserved. Then the stock is reduced, one reservation row per line and one order row are written, and the transaction is committed (`synchronous_commit = on`) before the client hears "accepted". Otherwise the order is rejected and nothing changes. Stock never goes below zero; a `CHECK` constraint enforces it.
- **After every run** — For every SKU, starting stock equals available stock plus reserved quantity. The order table holds exactly the orders the clients were told were accepted, each with exactly its own lines. Every decision matches the workload: an order is rejected if and only if it contains an out-of-stock SKU.
- **Workload** — 10,000 SKUs; ten start with zero stock, the others with more than any run can use. Each order is derived from its ID: 1 to 8 lines with distinct SKUs spread over the catalog, 1 to 3 units each. About 0.4% of orders contain an out-of-stock SKU and must be rejected.
  - *Saturated*: 64 concurrent clients, each sending its next order as soon as the previous one is decided (closed loop), for 10 seconds.
  - *Light*: 100 orders per second on a fixed schedule (open loop), for 10 seconds. Latency is measured from the scheduled arrival.
- **Environment** — 2-vCPU cloud VM, Intel Xeon @ 2.10 GHz, Linux 6.18, ext4. PostgreSQL 16.15 with default settings on the same machine (`synchronous_commit = on`, `fsync = on`, `wal_sync_method = fdatasync`, `shared_buffers = 128MB`). A probe of 300 one-row commits measured p50 235 µs and p99 1.26 ms. Go 1.24.7, driver `github.com/lib/pq` 1.12.3.
- **Benchmark** — `make bench MODULE=order-pipeline PROFILE=full`: 7 paired runs per comparison, the order inside each pair alternates, the report shows medians with the range across runs. Before every run the tables are reset to the same stock, vacuumed and analyzed, and a `CHECKPOINT` is taken. Every connection is warmed up first (the design's statements run once in a transaction that is rolled back), so no run pays for compiling functions or planning statements.
- **Bottleneck** — The baseline is CPU-bound. It used 616 ms of CPU time per 1,000 orders, client and server together; at 3,083 orders per second that is 1.9 CPU-seconds per second on a 2-CPU machine. Most of it goes to the 12 statements per order: each one is a message to the server, a wake-up of a backend process, a lookup and a reply. Commits are not the limit: PostgreSQL already lets concurrent commits share a WAL flush, so 1,000 commits needed 486 WAL syncs.

## Remodel

### Step 1 · one call per order

- **Change** — The loop moves into the database. `reserve_order(order_id, skus[], qtys[])` (PL/pgSQL, in [`reserve/schema.sql`](reserve/schema.sql)) locks the order's stock rows in SKU order with `SELECT … FOR UPDATE`, checks every line, and writes the reservation rows and the order row with three set-based statements. The client sends one statement per order; autocommit ends it with one commit.
- **What it removes** — 11 of 12 round trips per order.

### Step 2 · batched

- **Change** — One writer owns one connection. It blocks until the first order arrives, then takes every order that is already waiting (up to 256) and sends them in one call to `reserve_batch`. The function locks every SKU of the batch in SKU order, rejects the orders that cannot be served even on their own, and, if the rest fit together on every SKU, accepts them all with one `UPDATE`, one `INSERT` into `reservation` and one `INSERT` into `orders`. If stock is too scarce for that, it decides order by order in arrival order, exactly like `reserve_order`. Only after the transaction has committed does the writer answer each order. It never waits for more orders, so a lone order is reserved at once.
- **What it removes** — Commits and statements. At saturation, 32 orders share one round trip, one transaction and one WAL sync, and the writes that `reserve_order` runs for every order become three writes for the whole batch.
- **Error handling** — If a batch call fails, nothing of it has been committed. The writer then reserves the orders one by one, so a malformed order fails alone and the others still go through.

### Equivalence

The tests run every design against the same contract: accepted orders write everything, rejected orders leave no trace, an unknown SKU rejects, a malformed order fails without taking others along, nothing is oversold when 64 clients race for scarce stock, and an accepted order is visible to another connection at once. `reserve_batch` is checked against `reserve_order` on 300 random batches, with plenty of stock and with scarce stock: every accept flag, every stock level and every row must match. Every benchmark run repeats the database check above.

## Prove

### Both steps · saturated, 64 concurrent clients

| Metric | Row by row | Batched | Change |
| --- | ---: | ---: | ---: |
| Orders decided per second | 3,083 (2,961–3,226) | 10,364 (9,627–11,246) | **3.4×** |
| Latency p50 | 18.40 ms (17.64–19.40) | 5.78 ms (5.40–6.24) | −69% |
| Latency p99 | 57.83 ms (55.14–59.40) | 10.65 ms (9.03–17.16) | −82% |
| Round trips per order | 12.0 | 0.03 | −100% |
| Transactions per 1,000 orders | 1,000 | 31.2 | −97% |
| WAL syncs per 1,000 orders | 486 (468–505) | 31.6 (31.5–31.7) | −94% |
| WAL bytes per order | 1,335 (1,331–1,339) | 1,493 (1,466–1,499) | +12% |
| Machine CPU time per 1,000 orders | 616 ms (581–639) | 99 ms (91–109) | −84% |

### Step 1 · one call per order · saturated

| Metric | Row by row | One call | Change |
| --- | ---: | ---: | ---: |
| Orders decided per second | 2,926 (2,808–3,134) | 4,525 (4,200–4,896) | 1.5× |
| Latency p99 | 61.33 ms (57.25–63.89) | 36.36 ms (33.68–40.62) | −41% |
| Round trips per order | 12.0 | 1.0 | −92% |
| WAL syncs per 1,000 orders | 477 (473–497) | 75.1 (64.9–78.5) | −84% |
| WAL bytes per order | 1,341 (1,334–1,349) | 1,543 (1,536–1,548) | +15% |
| Machine CPU time per 1,000 orders | 636 ms (591–666) | 400 ms (376–436) | −37% |

### Step 2 · batched · saturated

| Metric | One call | Batched | Change |
| --- | ---: | ---: | ---: |
| Orders decided per second | 4,605 (4,227–5,096) | 10,246 (9,796–10,957) | 2.2× |
| Latency p99 | 36.43 ms (30.59–38.94) | 9.97 ms (9.23–16.11) | −73% |
| Orders per transaction (mean) | 1.0 | 32.1 | 32.1× |
| WAL syncs per 1,000 orders | 76.7 (68.4–79.0) | 31.6 (31.5–31.6) | −59% |
| Machine CPU time per 1,000 orders | 394 ms (351–433) | 100 ms (94–110) | −75% |

### Both steps · light load, 100 orders per second

| Metric | Row by row | Batched | Change |
| --- | ---: | ---: | ---: |
| Latency p50 | 2.49 ms (2.39–2.58) | 2.16 ms (2.06–2.19) | −13% |
| Latency p99 | 4.81 ms (4.17–9.09) | 4.08 ms (3.46–4.50) | −15% |
| Round trips per order | 12.0 | 1.0 | −92% |
| Orders per transaction (mean) | 1.0 | 1.0 | 1.0× |
| WAL syncs per 1,000 orders | 1,003 (998–1,007) | 1,007 (1,005–1,008) | ±0% |

At light load there is nothing to batch: every order gets its own transaction and its own WAL sync in both designs. The batched design is still a little faster, because one call replaces twelve round trips.

### Limits

- **One writer uses one database backend.** At 10,364 orders per second the batched design used 99 ms of CPU per 1,000 orders, about one of the two CPUs. The ceiling is that one backend process. A second writer would lock overlapping SKUs: two batches of 32 orders share a SKU most of the time, so they would mostly wait for each other. This is not measured here.
- **Round trips are cheap on this machine.** Client and server share one VM, so a round trip costs microseconds. Over a network every round trip adds the network latency, so the baseline gets slower and step 1 gains more. Measured here only on one machine.
- **Explicit row locks cost WAL.** `reserve_order` and `reserve_batch` lock rows with `SELECT … FOR UPDATE` before they change them, and PostgreSQL logs each row lock, 54 bytes per locked row, with 4.5 locked rows per order on average. That is where the extra WAL bytes in step 1 come from; batching does not remove them.
- **Scarce stock takes the slow path.** When a batch does not fit, `reserve_batch` falls back to deciding order by order. The tests cover that path; the benchmark, with plenty of stock, does not measure it. A flash sale on a few SKUs is the next scenario to add.
- **The logic lives in the database.** Steps 1 and 2 put the reservation rules into PL/pgSQL. That needs its own deployment, versioning and tests. Here the Go tests check the functions directly.
- **Not covered yet.** Idempotent retries of the same order, an outbox for the shipping order, and several warehouses.

## Run it yourself

You need PostgreSQL 14 or later and a role that may create a schema. In GitHub Codespaces, PostgreSQL is installed and started for you. Elsewhere, for example:

```bash
docker run -d --name pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
export PGURL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable'
```

Then, from the repository root:

```bash
make verify MODULE=order-pipeline                 # tests plus a short checked run
make bench  MODULE=order-pipeline PROFILE=quick   # about two minutes
make bench  MODULE=order-pipeline PROFILE=full    # about twelve minutes, as in the reference run
```

The benchmark works in its own schema, `make_it_fast_order_pipeline`, which it creates at the start and drops at the end. It warns when commits are not synced (`synchronous_commit` or `fsync` off), because then no design keeps the contract. Results go to `results/runs/`: a JSON file with every run and a Markdown summary. `go run ./cmd/bench -summarize FILE.json` prints the summary of an earlier run again. Share the summary with the *Report a benchmark replay* issue template.

## Code

- [`reserve/schema.sql`](reserve/schema.sql) — tables, `reserve_order` and `reserve_batch`
- [`reserve/reserver.go`](reserve/reserver.go) — the row-by-row baseline and the one-call design
- [`reserve/batched.go`](reserve/batched.go) — the batching writer
- [`reserve/schema.go`](reserve/schema.go) — setup, reset and the database check after every run
- [`reserve/workload.go`](reserve/workload.go) — catalog and orders, derived from their IDs
- [`reserve/reserve_test.go`](reserve/reserve_test.go) — contract tests
- [`cmd/bench`](cmd/bench) — load generator, measurements and report

## AI assistance

Code, tests and text were drafted with Claude (Anthropic). The module design follows a research brief from ChatGPT, which also reviews the module before it is merged. The numbers come only from the benchmark in this module, and every run is verified against the database.
