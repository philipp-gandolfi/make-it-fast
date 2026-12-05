# Changelog

## v0.2.0 — 2026-12-05

- **Order Pipeline module.** Three designs for reserving stock in PostgreSQL under one contract: row by row (one statement per line), one call per order (PL/pgSQL) and batched (one writer, one set-based call per batch, exact order-by-order fallback when stock is scarce). Malformed orders and repeated order IDs are refused by every design. After a lost connection the batched writer ends the old server session and resolves each order by its ID, so nothing is reserved twice. Contract tests, an equivalence test of the batch function against the single-order function that compares every row, and a benchmark that verifies the database after every run.
- **Reference run.** 3.9× more orders per second at 64 concurrent clients (2,947 → 10,960), p99 61.35 → 9.32 ms, CPU per order −86%, WAL per order +12%. Median of 7 paired runs on a 2-vCPU cloud VM with PostgreSQL 16 on the same machine. Open load at 100, 1,000 and 2,000 orders/s, the baseline's pool sizes and one to four batched writers are measured too; CPU is split into client and server sessions, and server activity is sampled from `pg_stat_activity`.
- **Red team.** ChatGPT reviewed the module before merge. All ten findings were fixed or measured; the list is in pull request #11.
- **Codespaces and CI.** The codespace installs and starts PostgreSQL; CI runs the module against a PostgreSQL 17 service.

## v0.1.0 — 2026-12-05

- **Order Log module.** Baseline (one fsync per order) and remodel (group commit), JSON and binary record formats, contract tests, and a benchmark with paired runs and on-disk verification.
- **Reference run.** 21.6× more durable orders per second at 64 concurrent clients with the same fsync-before-acknowledge contract. Median of 7 paired runs on a 2-vCPU cloud VM.
- **Case studies.** Six entries whose published numbers were checked against the primary source. Replays are pending.
- **Project setup.** Contribution rules, entry template, benchmarking guide, issue templates, link check and module verification workflows.
