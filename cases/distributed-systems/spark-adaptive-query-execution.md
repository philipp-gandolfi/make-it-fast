# Apache Spark — Query plans adapted at runtime (AQE)

- Category — Distributed Systems
- Entry type — External case study
- Status — 📄 published numbers checked against the source · replay pending
- Primary source — Wenchen Fan, Herman van Hövell and MaryAnn Xue, Databricks blog, "Adaptive Query Execution: Speeding Up Spark SQL at Runtime", 29 May 2020, https://www.databricks.com/blog/2020/05/29/adaptive-query-execution-speeding-up-spark-sql-at-runtime.html

## Measure

- Baseline — Spark SQL fixes the physical plan before execution, based on estimates that can be wrong or missing.
- Workload — TPC-DS data and queries with Adaptive Query Execution switched off and on.

## Remodel

- Change — Adaptive Query Execution (Spark 3.0, Databricks Runtime 7.0) re-optimizes the plan whenever a query stage finishes and real statistics are available. It coalesces shuffle partitions, switches join strategies and handles skewed joins.

## Prove

| Scenario | Result with AQE |
| --- | --- |
| Most improved TPC-DS query | about 8× faster |
| Ten most improved TPC-DS queries | about 1.3× to 8× faster |
| Queries with more than 1.1× speedup | 32 |

- Limits — Most queries change far less than the best case. The scale factor and cluster setup still need to be pinned down for an identical replay.
- Replay results — pending. Toggle `spark.sql.adaptive.enabled` on the same cluster and dataset.
