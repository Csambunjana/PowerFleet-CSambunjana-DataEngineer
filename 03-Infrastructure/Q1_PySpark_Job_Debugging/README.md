# Part 3, Question 1 — PySpark Job Debugging

**Files in this folder**

| File | What it is |
|---|---|
| `spark_job_fixed.py` | 1b: the rewritten job. Every change is explained in comments. |
| `test_spark_job_fixed.py` | Checks the rewrite gives the same scores as the original logic. |

**How to run** (repository root; setup is in the [root README](../../README.md#how-to-run-the-checks)). Needs Java 17+ and `pyspark` (installed by `requirements.txt`).

```bash
pytest 03-Infrastructure/Q1_PySpark_Job_Debugging -q
```

Expected: `2 passed` (the warning about pandas is harmless). It takes about 15 seconds because it starts a local Spark session.

What the tests do: they build tiny trips and events tables, run the rewritten `compute_risk_scores()` on them, and compare the result with a plain-Python copy of the original per-driver logic. Edge cases covered: a driver with zero distance, a driver with events but no trips, a null driver id, and an unknown event name.

What they do **not** do: read Parquet from S3, run at 15 million rows, or reproduce the skew. The job itself (`spark_job_fixed.py`) was not run on a cluster.

---

> **What was and was not run.** The brief says nothing in Part 3 needs to run locally. I still installed pyspark 4.3.0 (Java 21, in a local `.venv`) and ran `test_spark_job_fixed.py`. It checks that `compute_risk_scores()` returns the same scores as a plain-Python copy of the original per-driver logic, on a small dataset with edge cases (zero distance, events without trips, null driver ids, an unknown event name). Both tests pass. **Not tested:** reading S3 Parquet, the 15M-row scale, and the skew itself. The time savings below are estimates reasoned from the Spark UI table, not measurements. Docker is not installed, so Q2's compose file will not be run either.

### 1a. Diagnosis

**Reading the table first.**
- The stages add up to 2 + 3 + 165 + 15 + 18 + 22 = **225 min** (3 h 45 min; the brief says "over 4 hours", so about 15 minutes are probably scheduling gaps the table does not show). Stage 2 alone is **73%** of that.
- Data grew 3x (5M to 15M trips) but the runtime grew about 5.3x (45 min to 240 min). Runtime growing faster than data is the signature of skew or of per-item overhead, not of "needs a bigger cluster".
- Every stage uses 200 tasks. That is the default `spark.sql.shuffle.partitions`, which nobody has tuned to the data size.

One discrepancy I want to flag rather than hide: **the code contains no join.** The UI shows a "Join trips + events" stage (stage 2) that `spark_job.py` does not have. Either the UI run came from a different version of the job, or the table labels are approximate. I diagnose the metrics as they are and then the code as it is. The fix below removes the problem in both cases.

#### Issue 1: Skewed shuffle stage (stage 2: 2h45m, skew 47x)

*What the metrics say.* Skew of 47x means the slowest task took 47 times the median. A stage ends only when its slowest task ends. If the stage ran 165 min, the median task took about 165 / 47 = **3.5 min** and one task ran for roughly the whole 165 min while the other 199 sat idle.
Size follows the same pattern, if the time skew is also a size skew (an assumption). 12.3 GB over 200 partitions is about 61 MB per partition on average. A partition 47x larger is up to about **2.9 GB** in a single task (an upper estimate: when data is skewed, the median partition is smaller than the average). That explains the occasional `OutOfMemoryError`: that one task has to hold and sort/hash 2.9 GB, plus spill.

*What causes it.* The work is keyed by `driver_id`. A hot key sends a disproportionate share of rows to a single partition. Likely culprits, which I cannot confirm without the data: `NULL` or placeholder driver ids (for example `0`, `-1`, `"unknown"`) from devices that are not assigned, or one very large fleet whose driver ids dominate. Quick check on the real data: `events.groupBy("driver_id").count().orderBy(F.desc("count")).show(20)`.
The code makes this worse by shipping raw event rows to the key. It never reduces them before the shuffle.

*Fix and expected impact.* Aggregate to one row per driver on each side **before** joining, so each key appears once per side and a hot key cannot exist. The map-side partial aggregation also means the shuffle carries a few MB of partial sums instead of 12.3 GB of rows. Also drop `NULL` driver ids, and turn on AQE skew handling as a safety net. If skew is removed, the stage lasts about as long as the median task, so about **3-5 min instead of 165 min**.

#### Issue 2: Per-driver Python loop (code lines 38-94; shows up as stages 3, 4 and the long tail)

*What the code does.* For every active driver it runs two separate Spark actions (`.collect()[0]` on trips and `.collect()` on events), then builds a one-row DataFrame with `createDataFrame` and `union`s it onto the previous result.
- Each `collect()` is a separate Spark job with its own scheduling, planning and a **fresh scan of S3 parquet**. Nothing is cached, so the whole dataset is read 2 x D times, where D is the number of active drivers.
- Jobs run one after another from a single Python thread, so the cluster is mostly idle between tiny jobs.
- The union chain is D levels deep. Spark's plan analysis and optimisation cost grows with plan depth (about quadratically here), the lineage grows with every driver, and the plan lives in driver memory. This is a classic cause of a driver that gets slower and eventually runs out of memory.

*What the metrics say.* Stage 3 "Aggregate scores" takes 15 min with 3.2x skew, and stage 4 takes 18 min. The table does not show the number of jobs, so I would check the **Jobs** tab of the Spark UI. I don't have D, so here is an illustration, not a measurement: with 10,000 active drivers there are 20,000 jobs, and even 0.5 s of scheduling and planning overhead each is about **2.8 hours**. That overhead is independent of how much data each driver has, so it grows with the number of drivers, which matches the superlinear slowdown above.

*Fix and expected impact.* Replace the loop with two `groupBy("driver_id")` aggregations and one join. Spark then plans one job and processes all drivers in parallel. This removes the per-driver overhead entirely.

#### Issue 3: `collect()` of the driver list (stage 4: 18 min, 1 task)

*Metrics.* One task, 18 minutes, no shuffle. That is the `.distinct().collect()` on trips (code line 33): the distinct is computed over the full `trips` table, then every driver id is pulled into the Python driver's memory.
*Code cause.* The comment says "no date filter on read - we filter later", so the scan covers all history, not 30 days. The result is then needed only to drive the loop from Issue 2.
*Fix.* There is no need to collect. Active drivers fall out of `trip_stats` (a driver with at least one trip in the window). Stage 4 disappears: **-18 min**.

#### Issue 4: `coalesce(1)` on the write (stage 5: 22 min, 1 task)

*Metrics.* Stage 5 has exactly 1 task and takes 22 min, to write one small row per driver.
*Code cause.* `coalesce(1)` is a narrow dependency, so Spark does not just merge the output at the end. It collapses the upstream stage to a single task as well. All the work feeding the write (here, the whole union lineage) runs single-threaded on one executor. It is also a single point of failure and a single memory budget.
*Fix.* Remove `coalesce(1)`. Enable AQE partition coalescing (`spark.sql.adaptive.coalescePartitions.enabled`), which merges small shuffle partitions *after* the shuffle, so the write stays parallel and the file count stays small. Expected: **22 min to about 1 min**.

#### Issue 5: No partition pruning or column pruning on read (stages 0-1: 5 min)

Reads are 4.2 GB + 8.1 GB with 200 tasks each, then filtered by date later. Stage 0 and 1 skew is low (1.1x, 1.2x), so they are healthy but wasteful. Filtering on `trip_date` / `event_date` at read time and selecting only the needed columns lets Spark skip data it will not use (full effect needs date-partitioned storage, see 1c). `event_duration` is read but never used in the score, so it can be dropped. Expected: a modest gain now, a large one as history grows.

#### Issue 6: Correctness and reproducibility problems I would also raise

- `run_date` is `datetime.now()`, so a rerun or a backfill cannot be reproduced. It must come from Airflow's logical date.
- The window is `trip_date >= cutoff` with **no upper bound**. A rerun for an old date also counts everything after it. I added `<= run_date`. This is a deliberate behaviour change.
- "Active drivers" come from trips only, and score is `0` when distance is 0. A driver with many events and no recorded distance gets the best possible score, which hides risk. I preserved this behaviour in the rewrite, but I would raise it with the product owner.
- `trip_date` appears to be a UTC date. The README says trips must be localised for reporting, so "last 30 days" could be off by one day for some drivers. I did not change this without a decision from the business.

### 1b. Rewrite

Code: `spark_job_fixed.py`. Structure:

1. **`compute_risk_scores(trips, events)`**: pure DataFrame logic with no I/O. It can be tested on tiny local DataFrames.
   - `trip_stats`: `groupBy(driver_id)` with `sum(trip_distance)` and `count`.
   - `event_stats`: each event gets its weight through a map column (`Overspeeding` 3, `Harsh Braking` 2, `Harsh Cornering` 1, `Harsh Acceleration` 1, unknown 0) and the weights are summed per driver. This equals the original `sum(event_count * weight)`.
   - Left join `trip_stats` to `event_stats`. Each side has one row per driver, so the join cannot be skewed, and AQE can broadcast it.
   - `risk_score_per_1000km` is `risk_score / total_distance * 1000`, and 0 when distance is 0, as before.
2. **`run_risk_scoring`**: reads with date filters and column selection, calls the function above, writes to `risk_scores/date=<run_date>/` in overwrite mode, so a rerun replaces only its own folder.
3. **`build_spark`**: AQE settings on, so shuffle partitions are sized from the actual data and skewed partitions are split.
4. **CLI**: `spark_job_fixed.py YYYY-MM-DD`. Airflow passes `{{ ds }}`.

What I deliberately kept the same: output columns and their meaning, the weights, the "active driver" definition, and the per-1000 km normalisation.

Estimated effect (estimates, to be confirmed on the Spark UI):

| Stage | Before | After (estimate) | Why |
|---|---|---|---|
| Reads | 5 min | 3-5 min | Column pruning now; much less once data is date-partitioned |
| Join / aggregate (2 + 3) | 180 min | 5-10 min | Pre-aggregation, no skew, no per-driver jobs |
| Collect driver ids (4) | 18 min | 0 | Not needed |
| Write (5) | 22 min | about 1 min | No `coalesce(1)` |
| **Total** | **225 min** | **roughly 10-20 min** | |

This target is lower than the original 45 minutes, which is plausible because the original design already had the loop and the single-task write at 5M trips.

### 1c. If data grows to 100M trips

100M is about 6.7x today's 15M, so shuffle volume would be roughly 12.3 GB x 6.7, about 80 GB, if rows were shuffled. With pre-aggregation it stays small. These are the changes beyond the code:

1. **Do less work each day: compute incrementally.** The 30-day window means each day's raw data is re-read about 30 times. Instead, keep a small table of *daily per-driver partial sums* (`driver_id`, `date`, `distance`, `trip_count`, `weighted_event_score`). Each run aggregates only the new day from raw data, then the 30-day score is a sum of the last 30 daily rows. Raw data read drops about 30x. Late-arriving data is handled by recomputing the last few days (for example 3) on each run.
2. **Partition storage by date.** Lay out trips and events as `trip_date=YYYY-MM-DD/` so the date filter prunes whole folders. Within a partition, target 128-512 MB files and compact small ones; many tiny files make S3 listing and open costs dominate.
3. **Use a table format (Delta Lake or Apache Iceberg) instead of bare Parquet.** It gives atomic overwrites (readers never see half-written output), file-level statistics for pruning, compaction, schema evolution, and time travel for rerunning a bad day. Compression: Parquet with zstd or snappy.
4. **Size shuffle partitions from data, not the default 200.** Roughly 100-200 MB per shuffle partition, so 80 GB would be about 400-800 partitions. AQE does this automatically. Leave `spark.sql.shuffle.partitions` high and let AQE coalesce.
5. **Cluster sizing.** Autoscaling executors (EMR or Databricks) with spot instances for executors and an on-demand driver. Memory per executor sized for the largest partition after the skew fixes, not for the worst-case 2.9 GB task. With pre-aggregation, memory pressure should be much lower than today. I would measure before buying hardware.
6. **Monitor skew and data quality as part of the job.** Log the top driver-id counts and the null-key count each run, and fail or alert on a threshold. A new placeholder id from a firmware bug is the most likely way for the skew to return.
7. **Scheduling.** Airflow with `catchup=False` or a controlled backfill, `max_active_runs=1` so a slow run is never joined by a second one competing for the cluster, retries with backoff, an SLA alert, and a sensor that waits for the upstream partition to land before starting. The job takes `{{ ds }}` as its date so retries and backfills are idempotent.
8. **If the number of drivers itself explodes** (millions), the pre-aggregated driver tables are still small relative to the raw data, so this design holds. The next pressure point would be the write and downstream consumers, not the job.
