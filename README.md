# make-it-fast

> Make it work. Make it right. Make it fast.

[build-your-own-x](https://github.com/codecrafters-io/build-your-own-x) teaches the first step. This repo teaches the other two.

**Measure the baseline. Remodel the bottleneck. Prove the gain.**

Run the same workload against two designs. See where the time went, what changed, and what the new design costs.

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/philipp-gandolfi/make-it-fast?quickstart=1)

---

## Modules

Each module runs both designs on your machine, side by side.

| Module | Architecture change | Measured gain | Run it |
| --- | --- | --- | --- |
| [Order Log](modules/order-log/README.md) | One fsync per order → group commit | 21.6× durable orders per second, same durability | `make bench MODULE=order-log PROFILE=quick` |
| [Order Pipeline](modules/order-pipeline/README.md) | Row-by-row reservations → batched reservations in PostgreSQL | 3.9× orders per second, −86% CPU per order | `make bench MODULE=order-pipeline PROFILE=quick` |
| Shipment Tracker | Rebuild the status from the full history → read one row from a projection | Planned | |
| Invoice Clock | Full scan on every poll → indexed due queue | Planned | |

Order Log needs Go 1.24 or newer and `make` and takes about a minute. Order Pipeline also needs PostgreSQL 14 or later and takes about two minutes. In a codespace, both are installed for you.

## Case studies

Real systems, published before-and-after numbers, linked to the primary source.

📄 numbers published by the original authors · 🔁 replayed by make-it-fast

### Database

- 📄 **DuckDB — Top-N aggregation instead of window sorting.** TPC-H SF5: 6.15 s → 1.26 s, memory 7.9 GB → 1.5 GB. At SF10 with ten threads, the memory advantage reverses. [Case](cases/database/duckdb-top-n-aggregation.md)
- 📄 **SQLite — Small blobs in one database instead of one file each.** Reads about 35% faster than individual files, about 5× faster on Windows 10. [Case](cases/database/sqlite-small-blobs.md)

### Web Server

- 📄 **NGINX — Blocking file reads moved into thread pools.** About 1 → 9.5 Gbit/s in a benchmark that mixes blocking and non-blocking requests. [Case](cases/web-server/nginx-thread-pools.md)

### Programming Language

- 📄 **CPython — Inlined comprehensions (PEP 709).** Up to 2× for a comprehension microbenchmark, 11% on a benchmark derived from comprehension-heavy real-world code. [Case](cases/programming-language/cpython-inlined-comprehensions.md)

### Network Stack

- 📄 **Linux UDP receiver — Receive work sharded across SO_REUSEPORT sockets.** About 0.36–0.37 M → 1.11–1.15 M packets/s with 32-byte payloads. [Case](cases/network-stack/linux-udp-reuseport.md)

### Distributed Systems

- 📄 **Apache Spark — Query plans adapted at runtime (AQE).** Up to 8× faster on TPC-DS queries, and 32 queries more than 1.1× faster. [Case](cases/distributed-systems/spark-adaptive-query-execution.md)

More candidates are waiting for a check of their published numbers: [cases/CANDIDATES.md](cases/CANDIDATES.md)

**Know a published before-and-after?** Add it: one case per pull request, written with the [entry template](docs/entry-template.md). The rules are in [CONTRIBUTING.md](CONTRIBUTING.md).

## Walkthrough: Order Log

*One fsync per order vs. group commit. Same durability. Measured.*

| 64 concurrent clients, same machine | Baseline: fsync per order | Remodel: group commit | Change |
| --- | ---: | ---: | ---: |
| Durable orders per second | 5,071 | 109,740 | **21.6×** |
| Latency p50 | 12.29 ms | 0.54 ms | −96% |
| Latency p99 | 20.48 ms | 1.29 ms | −94% |
| fsync calls per 1,000 orders | 1,000 | 28.7 | −97% |
| CPU time per 1,000 orders | 75.9 ms | 5.2 ms | −93% |

Median of 7 paired runs on a 2-vCPU cloud VM (Intel Xeon @ 2.10 GHz, Linux 6.18, ext4, Go 1.24.7, fsync p50 118 µs). Every run is read back and checked against the log on disk. [Full results and raw data](modules/order-log/results/reference/full-2026-12-05.md)

**No install:** [open a codespace](https://codespaces.new/philipp-gandolfi/make-it-fast?quickstart=1), wait until the terminal is ready (about two minutes), then run `make bench MODULE=order-log PROFILE=quick`. Absolute numbers depend on the machine. Both designs run on the same one, so the comparison holds. A codespace runs on the free monthly hours of your own GitHub account.

```bash
git clone https://github.com/philipp-gandolfi/make-it-fast
cd make-it-fast
make bench MODULE=order-log PROFILE=quick
```

Needs Go 1.24 or newer and `make`. The quick run takes about a minute.

**The contract.** An order counts as accepted only after it is on disk (`fsync`). Both designs keep this promise, so the comparison is fair.

**Baseline.** Each order is written and synced on its own, one after the other.

**Remodel.** One writer takes every order that is already waiting, writes them together and syncs once. Then it acknowledges all of them. It never waits for more orders to arrive.

**The price.** At light load (100 orders per second) there is almost nothing to share. Nearly every order gets its own fsync in both designs, and the median latency is the same: 1.19 ms vs. 1.18 ms. The gain appears when orders queue up.

**Step 2, measured separately.** Switching the record format from JSON to a fixed 40-byte binary record adds 1.2× throughput (110,211 → 129,054 orders per second) and cuts the bytes per order by 67%. The commit strategy is the big lever. The format is the small one.

→ [Module walkthrough: how it works, what it costs, where it stops helping](modules/order-log/README.md)

## Contributing

One case study or module per pull request, written in English. Every entry needs a primary source, a declared workload, before-and-after numbers in the same units, and the trade-offs. Disclose AI assistance in every submission. See [CONTRIBUTING.md](CONTRIBUTING.md), the [entry template](docs/entry-template.md) and the [benchmarking guide](docs/benchmarking.md).

Ran the quick benchmark on your machine? Share the summary in an issue with the *Report a benchmark replay* template. Differences are as welcome as confirmations.

## License

Project code and benchmark scripts are licensed under [MIT](LICENSE). Original documentation and illustrations are licensed under [CC BY 4.0](LICENSE-CONTENT). Third-party material keeps its original license and attribution.

---

Inspired by CodeCrafters' build-your-own-x. make-it-fast is an independent project. The opening maxim is often associated with Kent Beck, who writes it as "Make it run, make it right, make it fast."

Built with AI assistance: code, tests and text drafted with Claude, research input from ChatGPT and Grok. Every number in this repo comes from a run you can repeat or from the linked primary source.
