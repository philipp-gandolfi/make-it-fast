# Changelog

## v0.1.0 — 2026-12-05

- **Order Log module.** Baseline (one fsync per order) and remodel (group commit), JSON and binary record formats, contract tests, and a benchmark with paired runs and on-disk verification.
- **Reference run.** 21.6× more durable orders per second at 64 concurrent clients with the same fsync-before-acknowledge contract. Median of 7 paired runs on a 2-vCPU cloud VM.
- **Case studies.** Six entries whose published numbers were checked against the primary source. Replays are pending.
- **Project setup.** Contribution rules, entry template, benchmarking guide, issue templates, link check and module verification workflows.
