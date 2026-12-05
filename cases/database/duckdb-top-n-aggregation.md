# DuckDB — Top-N aggregation instead of window sorting

- Category — Database
- Entry type — External case study
- Status — 📄 published numbers checked against the source · replay pending
- Primary source — DuckDB blog, "Fast Top N Aggregation and Filtering with DuckDB", 25 October 2024, https://duckdb.org/2024/10/25/topn

## Measure

- Baseline — Top N rows per group with a window function: `ROW_NUMBER()` per group, filtered with `QUALIFY`.
- Workload — TPC-H `lineitem` data at scale factors 1, 5 and 10.
- Environment — M1 MacBook Pro with 16 GB RAM, as stated in the post. The SF10 runs used a configured memory limit of 36 GB.
- Bottleneck — The window approach has to sort each group, and sorting needs more memory than an aggregation.

## Remodel

- Change — Since DuckDB 1.1, `min`, `max`, `min_by` and `max_by` accept a parameter N and return the top N values. The query keeps a bounded top-N set per group during aggregation instead of sorting whole groups.

## Prove

| Scenario | QUALIFY | max_by | Change |
| --- | ---: | ---: | ---: |
| SF1, runtime | 0.58 s | 0.24 s | 2.4× faster |
| SF1, memory | 1.7 GB | 0.2 GB | −88% |
| SF5, runtime | 6.15 s | 1.26 s | 4.9× faster |
| SF5, memory | 7.9 GB | 1.5 GB | −81% |
| SF10, 10 threads, runtime | 36.8 s | 25.4 s | 1.4× faster |
| SF10, 10 threads, memory | 15.7 GB | 17.1 GB | +9% |
| SF10, 1 thread, runtime | 115.7 s | 12.7 s | 9.1× faster |
| SF10, 1 thread, memory | 14.5 GB | 1.8 GB | −88% |

- Limits — With ten threads at SF10, the runtime gain fell to 1.4× and `max_by` used more memory than the window query. With one thread at SF10, the gain was 9.1×.
- Replay results — pending. Declare a tie rule first: equal ship dates can change which rows are selected, so compare both outputs with the same ordering.
