# NGINX — Blocking file reads moved into thread pools

- Category — Web Server
- Entry type — External case study
- Status — 📄 published numbers checked against the source · replay pending
- Primary source — Valentin Bartenev, NGINX blog, "Thread Pools in NGINX Boost Performance 9x!", June 2015, https://www.f5.com/company/blog/nginx/thread-pools-boost-performance-9x

## Measure

- Baseline — NGINX workers are event-driven. A disk read that misses the page cache blocks the worker, and every connection on that worker waits.
- Workload — A synthetic mix of blocking requests (files read from disk) and non-blocking requests. Load comes from `wrk`; server throughput is measured with `ifstat`.
- Environment — Two Intel Xeon E5645 processors, a 10 Gbit/s network interface and four hard drives in RAID10.

## Remodel

- Change — Thread pools, introduced in NGINX 1.7.11 and NGINX Plus Release 7, let workers hand blocking reads to a pool of threads (`aio threads`) and keep serving other connections in the meantime.

## Prove

| Metric | Without thread pools | With thread pools | Change |
| --- | ---: | ---: | ---: |
| Server throughput | about 1 Gbit/s | 9.5 Gbit/s | about 9× |

- Limits — The gain depends on reads that block on disk. When the working set fits in the page cache, there is little to hand off.
- Replay results — pending. Rebuild both `wrk` loads and the NGINX configuration from the post.
