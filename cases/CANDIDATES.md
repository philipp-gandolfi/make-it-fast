# Candidates

These case studies were proposed, but their published numbers have not been fully checked against the primary source yet. Pick one, find the primary source, check the numbers, and open a pull request with the [entry template](../docs/entry-template.md). See [CONTRIBUTING.md](../CONTRIBUTING.md) for what counts as checked.

| System | Architecture change | Status |
| --- | --- | --- |
| ClickHouse | Merge hash tables built in parallel before probing | To check |
| PostgreSQL 15 | Store single-column sort keys as datums | To check |
| TimescaleDB | SkipScan: jump to the next distinct key in an ordered index | To check |
| Apache DataFusion | Prune sorted Parquet row groups for top-N queries | To check |
| NGINX 1.9.1 | Shard listening sockets across workers with SO_REUSEPORT | Source found, numbers to check |
| ASP.NET Core 8 | Native AOT for a minimal JSON API | To check |
| Git | Changed-path Bloom filters for file history | Source found, numbers to check |
| Git | FSMonitor and untracked cache for `git status` | Source found, partly checked |
| Git | End merge-base traversal early | To check |
| PaSh | Parallelize unmodified shell pipelines | To check |
| Unix shell | Run non-interactive commands through `/bin/sh` | To check |
| VS Code | Piece tree instead of an array of lines | To check |
| Elasticsearch | Skip non-competitive blocks in numeric sorts | To check |
| WebKit | Sweep and collect garbage between frames | To check |
| V8 | Remove the arguments adaptor frame | To check |
| CRuby | YJIT for Rails hot paths | To check |
| rustc | Parallel compiler front end | Source found, partly checked |
| Clang | Post-link code layout with BOLT | To check |
| Linux | io_uring instead of legacy AIO | To check |
| Rust regex | Meta engine that composes specialized matchers | To check |
| simdjson | On-Demand parsing instead of a full DOM | Source found, numbers to check |
| UTF-8 validation | SIMD lookups instead of a scalar state machine | To check |
| GraphHopper | Precomputed landmarks to guide A* routing | To check |
| TiDB | Fewer round trips for order transactions in TPC-C | To check |
