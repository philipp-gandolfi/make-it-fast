# Changelog

## Unreleased

- **Order Pipeline module.** Three designs for reserving stock in PostgreSQL under one contract: row by row (one statement per line), one call per order (PL/pgSQL) and batched (one writer, one set-based call per batch, exact order-by-order fallback when stock is scarce). Contract tests, an equivalence test of the batch function against the single-order function, and a benchmark that verifies the database after every run.
- **Reference run.** 3.4× more orders per second at 64 concurrent clients (3,083 → 10,364), p99 57.8 → 10.7 ms, CPU per order −84%. Median of 7 paired runs on a 2-vCPU cloud VM with PostgreSQL 16 on the same machine.
- **Codespaces and CI.** The codespace installs and starts PostgreSQL; CI runs the module against a PostgreSQL 17 service.

## v0.1.0 — 2026-12-05

- **Order Log module.** Baseline (one fsync per order) and remodel (group commit), JSON and binary record formats, contract tests, and a benchmark with paired runs and on-disk verification.
- **Reference run.** 21.6× more durable orders per second at 64 concurrent clients with the same fsync-before-acknowledge contract. Median of 7 paired runs on a 2-vCPU cloud VM.
- **Case studies.** Six entries whose published numbers were checked against the primary source. Replays are pending.
- **Project setup.** Contribution rules, entry template, benchmarking guide, issue templates, link check and module verification workflows.
