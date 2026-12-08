# Order Log — One fsync per order vs. group commit

- Category — Database · Order & Fulfillment
- Entry type — Showcase module
- Reference run — [results/reference/full-2026-12-05.md](results/reference/full-2026-12-05.md) (raw data in the matching `.json`)

An order service must not lose an order it has confirmed. The usual way to keep that promise is a log: append the order, call `fsync`, then answer the client. This module shows how much the shape of that loop matters, while the promise stays exactly the same.

## Measure

- **Baseline** — `orderlog.SyncEach`. A lock-protected append writes one record and calls `fsync` before it returns. This is the design most people write first.
- **Contract** — `Append` returns only after the order's record has been written and the file has been synced with `fsync`. After every benchmark run, the log is read back: each acknowledged order must be in the file exactly once and unchanged, and nothing else may be there.
- **Workload** — Orders are derived from their ID (customer, SKU, quantity, price, timestamp), so every run is deterministic and checkable.
  - *Saturated*: 64 concurrent clients. Each sends its next order as soon as the previous one is acknowledged (closed loop), for 10 seconds.
  - *Light*: 100 orders per second on a fixed schedule (open loop), for 10 seconds. Latency is measured from the scheduled arrival, so time spent waiting in a backlog counts.
- **Environment** — 2-vCPU cloud VM, Intel Xeon @ 2.10 GHz, Linux 6.18, ext4, Go 1.24.7. A probe of 300 small write+fsync pairs measured p50 118 µs and p99 256 µs.
- **Benchmark** — `make bench MODULE=order-log PROFILE=full`: 7 paired runs per comparison, the order inside each pair alternates, and the report shows medians with the range across runs.
- **Bottleneck** — In the baseline every order waits for its own fsync, and all other orders wait behind the lock. Throughput is capped near one order per fsync. With 64 clients, the queue in front of the lock becomes the latency.

## Remodel

- **Change** — One writer goroutine owns the file. It blocks until the first order arrives, then takes every order that is already waiting (up to 1,024), encodes them into one buffer, issues one write and one fsync, and only then acknowledges each of them. It never waits for more orders, so a lone order is synced at once.
- **What it removes** — fsync calls. At saturation, about 35 orders share one fsync instead of one each.
- **Revised setup** — `orderlog.GroupCommit`. Same file flags, same encoding, same contract.
- **Equivalence** — The tests check that no order is acknowledged before an fsync covers it, that every acknowledged order is on disk exactly once and unchanged, and that the binary format detects corrupted and torn records. Every benchmark run repeats the on-disk check.

## Prove

### Step 1 · commit strategy · saturated, 64 concurrent clients

| Metric | Baseline | Group commit | Change |
| --- | ---: | ---: | ---: |
| Durable orders per second | 5,071 (4,740–5,242) | 109,740 (99,449–125,046) | 21.6× |
| Latency p50 | 12.29 ms (11.89–13.05) | 0.54 ms (0.48–0.60) | −96% |
| Latency p99 | 20.48 ms (18.32–22.36) | 1.29 ms (1.19–1.63) | −94% |
| fsync calls per 1,000 orders | 1,000 | 28.7 (28.6–29.1) | −97% |
| Orders per fsync (mean) | 1.0 | 34.8 (34.4–35.0) | |
| CPU time per 1,000 orders | 75.9 ms (73.5–81.9) | 5.2 ms (4.8–5.6) | −93% |

### Step 1 · commit strategy · light load, 100 orders per second

| Metric | Baseline | Group commit | Change |
| --- | ---: | ---: | ---: |
| Latency p50 | 1.19 ms (1.13–1.21) | 1.18 ms (1.16–1.21) | −1% |
| Latency p99 | 2.94 ms (2.10–3.70) | 3.42 ms (2.03–58.49) | +16% |
| fsync calls per 1,000 orders | 1,000 | 1,000 (980–1,000) | ±0% |
| Orders per fsync (mean) | 1.0 | 1.0 | |

At light load the two designs behave almost the same: nearly every order gets its own fsync. The p99 difference is within the spread between runs. One group-commit run had a single 58 ms outlier, which is why the range is wide.

### Step 2 · record format · saturated, 64 concurrent clients

| Metric | Group commit, JSON | Group commit, binary | Change |
| --- | ---: | ---: | ---: |
| Durable orders per second | 110,211 (99,911–119,856) | 129,054 (124,558–143,553) | 1.2× |
| Latency p50 | 0.54 ms (0.49–0.57) | 0.45 ms (0.40–0.47) | −16% |
| Latency p99 | 1.49 ms (1.41–1.79) | 1.35 ms (1.09–1.59) | −10% |
| CPU time per 1,000 orders | 5.3 ms (5.0–5.6) | 4.5 ms (4.0–4.8) | −14% |
| Bytes written per order | 121 | 40 | −67% |

The binary record is 40 bytes: a CRC-32C checksum and 36 bytes of fields. It is smaller and cheaper to encode, but it does not change how often the log waits for the disk. That is why the gain is small next to step 1.

### Limits

- **fsync speed decides the size of the gain.** This VM syncs in about 0.12 ms. Where fsync is slower, more orders arrive during each sync, so batches grow. Where storage ignores flushes (tmpfs, some caches), fsync is almost free and the gap shrinks. The benchmark prints a warning in that case. Run it with `-dir` on the disk you care about.
- **Group commit needs concurrency.** A single client that sends orders one at a time gets no benefit.
- **Closed-loop throughput depends on the number of clients.** With 64 clients, each waits about half a millisecond, so about 110,000 orders per second come through. More clients make batches larger until disk bandwidth or CPU sets the next limit.
- **Fail closed on write or fsync errors; recovery requires reopening.** After the first `Write` or `Sync` error, both designs fail closed and return that same error for every subsequent `Append` until the log is reopened, preventing new records from being written behind a torn or unsynced tail. Because the failed batch may still have left partial or unsynced bytes at the end of the file, a reader recovers up to the last good record by scanning with `orderlog.ReadFile` / `orderlog.Decode`—which returns the valid prefix of records decoded prior to any `ErrCorrupt` torn or checksum-mismatched tail—truncating the file after the last valid record (`int64(len(orders)) * orderlog.BinaryRecordSize` bytes for binary, or right after the last valid newline for JSON), and reopening the log for new appends.
- **What is not tested.** A real power cut. The tests prove that no order is acknowledged before fsync returns; what the drive does after that is up to the drive and the filesystem.

## Run it yourself

```bash
make verify MODULE=order-log                 # tests plus a short checked run
make bench  MODULE=order-log PROFILE=quick   # about a minute
make bench  MODULE=order-log PROFILE=full    # about eight minutes, as in the reference run
```

To measure a specific disk:

```bash
cd modules/order-log
go run ./cmd/bench -profile quick -dir /path/on/that/disk
```

Results go to `results/runs/`: a JSON file with every run and a Markdown summary. Share the summary with the *Report a benchmark replay* issue template.

## Code

- [`orderlog/log.go`](orderlog/log.go) — both designs, about 200 lines
- [`orderlog/order.go`](orderlog/order.go) — order record, JSON and binary encoding
- [`orderlog/orderlog_test.go`](orderlog/orderlog_test.go) — contract tests
- [`cmd/bench`](cmd/bench) — load generator, on-disk verification and report

## AI assistance

Code, tests and text were drafted with Claude (Anthropic). Research input came from ChatGPT and Grok. The numbers come only from the benchmark in this module, and every run is verified against the log on disk.
