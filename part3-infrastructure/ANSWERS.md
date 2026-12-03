# Part 3: Infrastructure

Status: **Part 3 complete (Q1, Q2, Q3 and Decision Log).**

---

## Question 1: PySpark job debugging

> **What was and was not run.** The brief says nothing in Part 3 needs to run locally. I still installed pyspark 4.3.0 (Java 21, in a local `.venv`) and ran `test_spark_job_fixed.py`. It checks that `compute_risk_scores()` returns the same scores as a plain-Python copy of the original per-driver logic, on a small dataset with edge cases (zero distance, events without trips, null driver ids, an unknown event name). Both tests pass. **Not tested:** reading S3 Parquet, the 15M-row scale, and the skew itself. The time savings below are estimates reasoned from the Spark UI table, not measurements. Docker is not installed, so Q2's compose file will not be run either.

### 1a. Diagnosis

**Reading the table first.**
- The stages add up to 2 + 3 + 165 + 15 + 18 + 22 = **225 min**. Stage 2 alone is **73%** of that.
- Data grew 3x (5M to 15M trips) but the runtime grew about 5.3x (45 min to 240 min). Runtime growing faster than data is the signature of skew or of per-item overhead, not of "needs a bigger cluster".
- Every stage uses 200 tasks. That is the default `spark.sql.shuffle.partitions`, which nobody has tuned to the data size.

One discrepancy I want to flag rather than hide: **the code contains no join.** The UI shows a "Join trips + events" stage (stage 2) that `spark_job.py` does not have. Either the UI run came from a different version of the job, or the table labels are approximate. I diagnose the metrics as they are and then the code as it is. The fix below removes the problem in both cases.

#### Issue 1: Skewed shuffle stage (stage 2: 2h45m, skew 47x)

*What the metrics say.* Skew of 47x means the slowest task took 47 times the median. A stage ends only when its slowest task ends. If the stage ran 165 min, the median task took about 165 / 47 = **3.5 min** and one task ran for roughly the whole 165 min while the other 199 sat idle.
Size follows the same pattern. 12.3 GB over 200 partitions is about 61 MB per partition. A partition 47x larger is about **2.9 GB** in a single task. That explains the occasional `OutOfMemoryError`: that one task has to hold and sort/hash 2.9 GB, plus spill.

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

---

## Question 2: Docker for Production

> **What was and was not run.** Docker is not installed, so no container was started. `check_compose.py` parses `docker-compose.prod.yml` and checks for the problems below (published ports, no restart policy, no healthchecks, secrets in environment, dev bind mounts, missing volumes, and so on). It passes the corrected file and reports 32 problems in the original, so the checker does tell them apart. That proves the file is well-formed YAML with the right structure. It does **not** prove that Kafka, Zookeeper and Postgres start, or that the healthcheck commands exist in those images. Run `docker compose -f docker-compose.prod.yml config` and then `up` in a test environment first.

### 2a. What is wrong, and what actually goes wrong

Ordered by how much damage each one does. "Original line" refers to `resources/docker-compose.yml`.

#### Data loss

| # | Problem (original lines) | What goes wrong in production |
|---|---|---|
| 1 | **Kafka and Zookeeper have no volumes** (9-19, 4-7). Postgres has one. | Their data lives in the container's writable layer. `docker compose up` after an image bump, `down`, or a host reboot that recreates the container **deletes every message not yet consumed and all topic and offset metadata**. Consumers then restart with no committed offsets, and with `AutoOffsetReset=Latest` (Part 2) skip the backlog. Postgres survives, Kafka does not, so the two silently disagree. |
| 2 | **Postgres runs on one host with only a Docker volume** (45-47). No backup, no replica. | A dead disk or an accidental `docker volume rm` / `compose down -v` is permanent data loss. A named volume is not a backup. Needs scheduled dumps or WAL archiving, with a tested restore. |
| 3 | **Replication factor 1 on a single broker** (19). | Any broker restart is an outage; losing the disk loses the topic. Fine for a laptop, not for the system of record for safety events. |
| 4 | **Topics auto-create** (default `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`). | A typo in a topic name creates a new empty topic with default partitions and replication. The producer "succeeds" and the consumer waits forever on the real topic. Events go to the wrong place with no error. |

#### Security

| # | Problem | What goes wrong |
|---|---|---|
| 5 | **Credentials in the compose file** (30-31, 43-44): `admin` / `admin123`. | The file is in git, so anyone with repo access, now and in the history, has the DB password. Environment variables are also readable with `docker inspect` and in `/proc`. Rotating requires editing and committing. |
| 6 | **Postgres publishes 5432** (39-40) with that password. | Port 5432 is bound on all host interfaces. Anyone on the network (or the internet if the host has a public IP) can try `admin/admin123`. Docker also edits iptables itself, so a host firewall like `ufw` often does **not** protect published container ports. |
| 7 | **Kafka publishes 9092 with `PLAINTEXT` and no auth** (13-14, 18). | Anyone who can reach the port can read or write every topic. And `ADVERTISED_LISTENERS` says `kafka:9092`, a name that only resolves inside the Docker network, so outside clients connect, get redirected to an unresolvable hostname, and fail. Looks open, but does not work. |
| 8 | **The app connects as `admin`**, the Postgres superuser (30, 43). `POSTGRES_USER` in the official image is always a superuser. | A bug or SQL injection in the processor (compare Part 2) can drop tables, read every database, or run OS commands via `COPY ... PROGRAM`. The app needs INSERT on one or two tables. |
| 9 | **Container runs as root with a writable filesystem and all capabilities** (no `user`, `read_only`, `cap_drop`). | A compromise of the processor becomes root inside the container, with a much easier path to escape. |
| 10 | **Source code is bind-mounted** (`./processor:/app`, 34) and **`build:` happens on the host** (22). | Whatever is on the host's disk at that moment is what runs, so two hosts can run different code. Someone editing a file on the server changes production with no review or git history. You cannot roll back to "the version from Tuesday". |

#### Availability and operations

| # | Problem | What goes wrong |
|---|---|---|
| 11 | **`depends_on` with no `condition`** (11-12, 23-25). It only controls start *order*. | The processor starts the moment Kafka's and Postgres's containers *exist*, not when they accept connections. Postgres takes seconds to initialise (much longer on first start with `init.sql`), Kafka waits for Zookeeper. The processor crashes on startup, and with no restart policy it **stays down**. |
| 12 | **No `restart` policy on any service.** | The default is `no`. A crash, an OOM kill, or a host reboot leaves the pipeline off until someone notices. Nightly jobs miss their window silently. |
| 13 | **No healthchecks.** | Docker cannot tell "running" from "working". A hung processor looks healthy. Nothing can restart it, and `depends_on` cannot wait for real readiness. |
| 14 | **No memory or CPU limits.** | One leaking service (Part 2's consumer leaked until OOM) takes all host memory. Linux's OOM killer then picks a victim, and it is often Postgres, the biggest process. A leak in the processor corrupts or stops the database. |
| 15 | **No log rotation, and a host bind mount over `/var/log`** (35). The default `json-file` driver never rotates. | Logs fill the disk, which then stops Postgres and Kafka too (disk full is a common cause of a Postgres crash). Mounting a host directory at `/var/log` also hides whatever the image keeps there, and the host directory needs matching ownership, so it fails with permission errors when the UID differs. Logs should go to stdout. |
| 16 | **No graceful shutdown time** (default stop timeout 10 s). | `docker stop` sends SIGTERM, waits 10 s, then SIGKILL. A consumer flushing a batch and committing offsets (Part 2) can be killed mid-write. This is a source of duplicates and lost batches at every deploy. |
| 17 | **A single `event-processor` instance, started with `up -d`.** | Recreating the container stops the old one before the new one is ready, so every deploy is downtime, and any crash is an outage. |
| 18 | **Floating image tag** `postgres:15` (38) and no versioned application image. | `docker compose pull` can move you to a newer minor version without anyone deciding to. The app image is built locally and has no tag to roll back to. |
| 19 | **No explicit network** (everything on the default network). | Fine for three containers, but there is no boundary between services, and nothing marks which ones may be reached from outside. |
| 20 | `version: '3.8'` (1). | Obsolete in Compose v2, which prints a warning and ignores it. Harmless but confusing. |
| 21 | Zookeeper-based Kafka. | Confluent has moved to KRaft (no Zookeeper); it is an extra component to run and patch. Not urgent, but plan it. |

### 2b. Corrected file, and what I would actually use

**The file: `docker-compose.prod.yml`** for a **single host**. How each item is handled:

| Issues | Change |
|---|---|
| 1 | Named volumes `zk-data`, `zk-log`, `kafka-data` (and the existing `pgdata`). |
| 3, 4 | Auto topic creation off. Replication stays 1 because there is one broker; the file says so. |
| 5 | Docker `secrets:` with `POSTGRES_PASSWORD_FILE` and `DB_PASSWORD_FILE`; the password file is git-ignored and generated with `openssl`. The app has to read `DB_PASSWORD_FILE` (small code change). |
| 6, 7, 19 | No `ports:` anywhere. Services share an `internal: true` network named `backend`. Admin access uses `docker compose exec`, or an SSH tunnel. |
| 8 | Not fully fixed in the file: the image makes `POSTGRES_USER` a superuser. Fix in `init.sql` (below), then change `DB_USER`. |
| 9 | `user: 10001:10001`, `read_only: true` with a `tmpfs` for `/tmp`, `cap_drop: [ALL]`, `no-new-privileges`. |
| 10, 18 | An image from a registry with a required, immutable `PROCESSOR_TAG` (the compose file refuses to start without it). No source mount. Postgres pinned to `15.8`. |
| 11, 13 | `healthcheck` on every service and `depends_on: condition: service_healthy`. |
| 12 | `restart: unless-stopped`. |
| 14 | `deploy.resources.limits` on every service, and a JVM heap cap on Kafka that fits inside its limit. |
| 15 | Rotation on all services (10 MB x 5 files) and no `/var/log` mount. |
| 16 | `stop_grace_period: 60s` and `init: true` so SIGTERM reaches the app. |
| 17 | `replicas: 2` for the processor. During a deploy, restart the replicas one at a time (`docker compose up -d --no-deps --scale ...` or a short script). Kafka consumers share a group, so one running consumer keeps processing while the other restarts. This only helps if the topic has at least 2 partitions. |
| 20 | `version:` removed; `name:` added. |

**Least-privilege role** (issue 8). Add to `init.sql`, then set `DB_USER` to `fleet_app`:

```sql
CREATE ROLE fleet_app LOGIN PASSWORD :'app_password';   -- supply via psql variable or a one-off secret
GRANT CONNECT ON DATABASE fleet_db TO fleet_app;
GRANT USAGE ON SCHEMA public TO fleet_app;
GRANT INSERT, SELECT ON driver_events TO fleet_app;
```

**What I could not verify, and you should check before relying on it:**
- Healthcheck commands (`nc` in the Zookeeper image, `kafka-broker-api-versions` in the Kafka image) are what I believe those images contain. They have not been run.
- The processor healthcheck assumes the app touches `/tmp/healthy`. That app code was not in the assessment, so it is an assumption.
- `deploy.replicas` and `deploy.resources.limits` are honoured by Docker Compose v2 outside Swarm. Older v1 ignores them.

**What I would use instead, if I were free to choose.** For the data stores, **managed services** (Amazon RDS for PostgreSQL or Aurora, and Amazon MSK or Confluent Cloud for Kafka), with the container platform running only the stateless processor. Reasoning: the two things this compose file cannot give you are what managed services sell, namely replication across availability zones and backups with point-in-time restore. Both are expensive to build and easy to get wrong with a team of 5. The cost is money, and the budget is unknown. A reasonable compromise is managed Postgres (the system of record, and cheap) with self-hosted Kafka, since Kafka can be rebuilt from its producers, but only if device data can be replayed, which I do not know. The compose file above is the fallback when budget rules that out, and it is explicitly single-host.

### 2c. "Compose in production, or Kubernetes?"

**My answer: not Kubernetes now. Stay on Compose short term, but put the stateful parts on managed services, and look at a managed container service (such as AWS ECS on Fargate) before Kubernetes if zero-downtime deploys become a hard requirement.** The reasoning, against each factor you listed:

| Factor | Assessment |
|---|---|
| **Team: 4 engineers, 1 DevOps** | Kubernetes adds a platform to operate: cluster upgrades every few months, networking and ingress, RBAC, storage classes, certificate and secret management, and debugging a new class of failures. With one DevOps person, that person becomes the on-call platform team and a single point of failure. The managed control plane does not remove most of this; it removes the control plane only. |
| **Services: 3 today, 6-8 in a year** | Compose handles 6-8 services on one or two hosts without trouble. Kubernetes starts paying for itself later, roughly past 10-15 services, multiple teams, or many environments. I would not choose it for 8. |
| **Zero-downtime deployments** | This is the real weakness of plain Compose: `up -d` recreates a service, so there is a gap, and there is no built-in rolling update or automatic rollback. For the **Kafka consumer** this is manageable (two replicas, restart one at a time, as in the file). For anything behind HTTP, such as the .NET dashboard API, you would need a reverse proxy with health checks (Traefik or nginx) in front. If that becomes something to maintain, this is the point to move, to a managed service with rolling deploys, health-based replacement and rollback built in, rather than to Kubernetes. |
| **Budget** | Kubernetes' costs are mostly the engineer-time above plus the node overhead. As far as I know, EKS charges about $73 per month per cluster for the control plane alone (please verify current pricing), before nodes, load balancers and monitoring. ECS on Fargate has no control-plane fee. Compose on one or two small instances is the cheapest, which matters when the budget is tight. |

**Triggers that would change my answer**, so the decision is not permanent: more than about 10 services; a need for autoscaling or scheduling across several hosts; a second environment per team; a hire with real Kubernetes experience; or an SLA that a single host cannot meet (one host is one failure domain, whichever tool you use). Until one of those happens, the time is better spent on backups, monitoring, alerting and deploy automation, which Kubernetes would also need.

One thing to say clearly to the team: **the biggest risk in this file is not Compose, it is running Kafka and Postgres on the same single host as the application.** Moving that is worth more than choosing an orchestrator.

---

## Question 3: Airflow DAG code review

> **What was and was not run.** Airflow is not installed, so the DAG was never executed. This is a review by reading. The code snippets below were syntax-checked only. Line numbers refer to `resources/sample_airflow_dag.py`.

### 3a. PR review

**Summary.** Thanks for getting the whole flow into one DAG: extract, transform, load and notify are the right four steps, and the dependency chain at the bottom is clear. I can't approve it yet. The biggest problems are not style: the DAG as written would **leak production credentials, delete the wrong day's data when it backfills, and report success when steps have failed**. Most of this is a handful of fixes, and I've put the order I'd do them in at the bottom (3b).

Two questions that change the review: (1) Does `/api/events/daily` accept a date parameter? The call at line 28 does not send one. (2) Which executor do you run on (Local, Celery, Kubernetes)? It decides how serious the `/tmp` issue is.

---

#### 🚫 Must fix before merge

**1. Three secrets are hard-coded in the file** (lines 30, 51, 79): an API bearer token, the warehouse password `warehouse_prod_2024!`, and the Slack webhook URL.
- *Consequence:* They are now in git history, visible to everyone with repo access and in every clone. Whoever has the warehouse password can write to the production warehouse. Anyone with the Slack URL can post as your pipeline. Deleting them in a later commit does not remove them from history.
- *Fix:* Create an Airflow **Connection** for each (`fleet_api`, `warehouse`, `slack`) or use a secrets backend (AWS Secrets Manager, Vault), and read them through hooks. **Rotate all three now**, whatever happens to this PR. If the token and password are real, treat them as leaked.

**2. Backfill deletes and rewrites the wrong day** (`catchup=True` line 21, `CURRENT_DATE` line 60, API call line 28).
- *What happens:* The first time this DAG is deployed with `start_date=2025-01-01` and `catchup=True`, Airflow creates **one run for every day since then**, up to 5 at a time (`max_active_runs=5`). Every one of those runs calls `/events/daily` with no date, so each fetches the **same current payload**. And every run executes `DELETE ... WHERE event_date = CURRENT_DATE`, which is **today**, not the run's date.
- *Consequence:* Hundreds of runs each wipe today's rows and reload them, while the historical days are never loaded (or are loaded as copies of today's data). Rerunning a failed day has the same problem. It is both data loss and silently wrong data, and it is not idempotent.
- *Fix:* Make every step a function of the run's **logical date**: pass `{{ ds }}` (or `data_interval_start`) to the API (`params={"date": ds}`), and delete/insert `WHERE event_date = %s` with that same date. Decide `catchup` on purpose: `False` unless you really intend a backfill. (If the API cannot return a past date, backfill is impossible and `catchup=True` must go.)

**3. The load step builds SQL by string formatting** (lines 63-67).
- *Consequence:* Event fields come from an external API. A value containing a quote (`O'Brien`, or any `event_name` with an apostrophe) makes the statement fail. A malicious or corrupted value can run arbitrary SQL as `etl_user` (SQL injection). The unquoted `{event['duration']}` is injectable too.
- *Fix:* Use parameterised queries, and batch them (`psycopg2.extras.execute_values`, or `COPY`). Same fix removes the one-statement-per-row slowness.

**4. The load can delete a day and load nothing** (lines 60-69).
- *Consequence:* If the API returns an empty list or an error body (see 6), the code still runs `DELETE`, inserts zero rows, commits, and reports success. The warehouse now has an empty day, and nothing says so.
- *Fix:* Fail the task (`AirflowFailException`) when there are zero events, unless an empty day is valid and you check for it explicitly. Do the delete and insert in **one transaction**, and close the connection in a `with` / `finally` block. Today an exception between lines 47 and 71 leaks the connection (there is no `try/finally`).

**5. A failed transform is ignored, so stale data gets loaded** (line 42).
- *What happens:* `subprocess.run(...)` without `check=True` never raises when the script exits non-zero. The task succeeds, and the load step reads `/tmp/transformed_events.json`, which is **whatever was left there by the previous run** (or is missing).
- *Consequence:* Yesterday's events are loaded as today's, and the Slack message says "pipeline completed". This is the worst kind of failure: silent and wrong. It also means "validate" in the docstring never actually blocks bad data.
- *Fix:* `check=True` (and a `timeout`), or better, import the transform as a function and call it, so errors show up as normal task failures with tracebacks. Don't run `python` from a hard-coded `/opt/scripts` path; that script is not versioned with the DAG.

**6. The API call has no timeout and no error check** (lines 28-32).
- *Consequence:* Without a `timeout`, a hung API holds a worker slot forever (the default is to wait indefinitely). Without `raise_for_status()`, a 401 or 500 returns an error JSON, which `response.json()` happily parses, and `json.dump` writes to disk as if it were events. Then `len(data)` prints "Extracted 2 events" for `{"error": "...", "status": 401}`, and the bad file flows downstream.
- *Fix:* `requests.get(..., timeout=(5, 60))`, `response.raise_for_status()`, check the response shape, and handle pagination if the API pages. Retries belong on the task (see 8).

**7. Tasks hand data over through shared `/tmp` files** (lines 34, 42, 54).
- *Consequence, with the current settings:* `max_active_runs=5` means up to five runs execute at once, and all of them read and write the **same** `/tmp/daily_events.json` and `/tmp/transformed_events.json`. They overwrite each other, so one day's load can contain another day's data. On a Celery or Kubernetes executor each task may run on a different machine or pod, and the file written by `extract` does not exist where `load` runs, so the DAG cannot work at all.
- *Fix:* Run-scoped locations in shared storage, for example `s3://bucket/events/{{ ds }}/raw.json`, passing only the **path** between tasks (XCom is fine for a path; it is not for data). If you stay on a single worker with `max_active_runs=1`, this becomes a follow-up (see 3b), but it should not stay.

---

#### ⚠ Should fix

**8. No retries, timeouts or failure alerts** (the DAG has no `default_args`).
- *Consequence:* One network blip at 02:00 fails the run permanently, with no retry. Nobody is told: the Slack message is sent only after all earlier tasks succeed (default trigger rule), so **success is announced but failure is silent**. The first person to notice is an analyst with an empty report.
- *Fix:* `default_args = {"retries": 3, "retry_delay": timedelta(minutes=5), "retry_exponential_backoff": True, "execution_timeout": timedelta(minutes=30), "on_failure_callback": notify_failure}` plus `dagrun_timeout`.

**9. Row-by-row inserts** (lines 62-67). Covered by 3 for safety; for speed: one round trip per event means a day of 50,000 events (Part 4's peak is 50,000 an hour) takes minutes to hours and holds the transaction (and the delete's lock) the whole time. `execute_values` or `COPY` into a staging table, then one `INSERT ... SELECT`, is far faster and shorter.

**10. Clean up the load: use a hook.** `PostgresHook(postgres_conn_id="warehouse")` gives connection reuse, secret handling and testing for free, instead of a raw `psycopg2.connect`. Same for `HttpHook` on the API and `SlackWebhookHook` (Slack provider) for the notification.

**11. The notification step.** `datetime.now()` in the message (line 80) is the wall-clock time, not the data date, so a rerun of a past day says it "completed at" today's time. Put `{{ ds }}` in the message, add a `timeout=10`, and decide whether a Slack outage should turn the whole DAG run red even though the data is loaded (I would not; use `trigger_rule` and `retries` or let it fail soft).

**12. The transform step has an implicit contract.** The load step expects the keys `id`, `driver_id`, `org_id`, `event_name`, `duration` and `date`, but nothing checks them. A change in the transform script produces a `KeyError` halfway through an insert loop. Validate the schema after transform (a few lines, or `pydantic`/`pandera`) and fail early.

**13. Missing unique key / idempotency at the table level.** Even with fixed deletes, a `UNIQUE (event_id)` constraint plus `ON CONFLICT DO UPDATE` is the safety net that makes retries harmless, the same principle as Part 2.

---

#### 💡 Suggestions

- **Use `schedule=` instead of `schedule_interval=`** (deprecated since Airflow 2.4) and a timezone-aware `start_date` (`pendulum.datetime(2025, 1, 1, tz="UTC")`). Note that a run scheduled at 02:00 on day D covers the data interval of day D-1, which is another reason `CURRENT_DATE` was wrong.
- **TaskFlow API** (`@dag`, `@task`) makes data passing and context (`ds`) clearer than four `PythonOperator`s. Optional.
- **Add `tags`, `owner`, `doc_md`, `catchup`, `max_active_runs=1`** so the DAG explains itself in the UI.
- **Use `logging`, not `print`,** so messages carry task context.
- **Put the transform in a package the DAG imports,** and give it unit tests, rather than a script path on the worker.
- **A DAG-import test** (`DagBag(...).import_errors == {}`), and tests for the load logic using a temporary database, would have caught several of the above.
- **Add data-quality checks** between transform and load (row count within a band of yesterday's, no null ids). The docstring promises validation but the code only prints a count.

**Sketch of the three most important fixes**, to make the discussion concrete (not a full implementation):

```python
import subprocess
from contextlib import closing

import requests
from airflow.exceptions import AirflowFailException
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


def extract_events(ds: str, **_) -> str:
    api = BaseHook.get_connection("fleet_api")                       # secret lives in Airflow, not in git
    resp = requests.get(
        f"{api.host}/api/events/daily",
        params={"date": ds},                                         # run's date, not "today" (confirm the API supports it)
        headers={"Authorization": f"Bearer {api.password}"},
        timeout=(5, 60),                                             # never hang a worker
    )
    resp.raise_for_status()                                          # 4xx/5xx is a failure, not data
    events = resp.json()
    if not isinstance(events, list):
        raise AirflowFailException(f"unexpected API payload for {ds}: {type(events).__name__}")
    path = f"/data/{ds}/raw.json"                                    # run-scoped (use S3 on a multi-worker executor)
    ...
    return path


def transform_events(ds: str, **_) -> None:
    subprocess.run(["python", "/opt/scripts/transform_events.py", f"/data/{ds}/raw.json", f"/data/{ds}/clean.json"],
                   check=True, timeout=600)                          # a failing transform now fails the task


def load_to_warehouse(ds: str, **_) -> None:
    events = ...                                                     # read /data/{ds}/clean.json
    if not events:
        raise AirflowFailException(f"no events for {ds}; refusing to delete that day's partition")
    rows = [(e["id"], e["driver_id"], e["org_id"], e["event_name"], e["duration"], e["date"]) for e in events]
    hook = PostgresHook(postgres_conn_id="warehouse")
    with closing(hook.get_conn()) as conn, conn:                     # `with conn` = one transaction: commit, or roll back on error
        with conn.cursor() as cur:
            cur.execute("DELETE FROM fact_events WHERE event_date = %s", (ds,))
            execute_values(
                cur,
                "INSERT INTO fact_events (event_id, driver_id, org_id, event_type, duration, event_date) VALUES %s",
                rows,
            )
```

with `catchup=False`, `max_active_runs=1`, and `default_args` carrying `retries` and `on_failure_callback`.

### 3b. Reply to "what are the top 3 things I should fix before we merge?"

> You're right not to try to fix everything. Here's the minimum I need to see, in this order, and why. Each one takes less time than it looks, and together they turn this from "can silently lose or corrupt data" into "fails loudly and can be rerun safely".
>
> **1. Take the three secrets out of the file, and rotate them.** Put them in Airflow Connections and read them with hooks (or `BaseHook.get_connection`). Then ask the platform team to rotate the API token, the warehouse password and the Slack URL, because they are in git history now. I can't merge a PR that adds a production password to the repo, and this is the one fix you can't do later: the longer it sits in history, the more copies exist.
>
> **2. Make the load safe to run, and re-run, for one specific day.** Pass `{{ ds }}` through to the API call and to the `DELETE`/`INSERT` (so it never touches `CURRENT_DATE`), use parameterised SQL with `execute_values`, do delete and insert in one transaction, fail if there are zero events, and set `catchup=False` and `max_active_runs=1`. That single change fixes the backfill problem, the SQL injection, the "empty day" problem, and the five runs fighting over the same `/tmp` files (so the shared-`/tmp` race can wait, below).
>
> **3. Make failures visible instead of swallowed.** Add `check=True` to the `subprocess.run`, and `timeout=` and `raise_for_status()` to the API call. Without this, a broken transform means we load yesterday's file and Slack says "completed". It's three one-line changes.
>
> **What can wait for a follow-up PR (please open a ticket for each):**
> - Retries, `execution_timeout` and a failure alert. (Important, and I'd do it next. It isn't a data-loss risk by itself, because fix 3 makes failures loud.)
> - Replacing `/tmp` with S3 or other run-scoped shared storage. This is safe to defer **only because** fix 2 sets `max_active_runs=1`, **and only if** you run on one worker. If you're on Celery or Kubernetes, tell me and this moves into the must-fix list, because `load` won't be able to see `extract`'s file.
> - Switching to `PostgresHook` / `HttpHook` / Slack provider (the secrets are already out of the code after fix 1).
> - `COPY`/staging-table loads for speed, `UNIQUE (event_id)` and `ON CONFLICT`, the `schedule=` rename, TaskFlow, schema validation after transform, docs and tags, and a DAG import test.
>
> Push those three and I'll re-review straight away. Ping me if any of them is blocked, particularly if the API doesn't accept a date, since then we need to talk about what a backfill can even mean.

---

## Decision Log (Part 3)

**Assumptions I made**
- **Cloud and tooling:** AWS-style environment (S3 appears in the Spark job; ECS and RDS/MSK are my examples). Nothing in the assessment states a provider. Airflow 2.x with the Postgres and Slack providers available. Spark 3.2+ (AQE on by default).
- **Spark (Q1):** The Spark UI table is accurate for the job in the repo even though it shows a join the code does not contain. I assumed the 47x skew comes from a hot or `NULL` `driver_id`, and wrote how to check it. `trip_date` is a UTC date. The "active driver" definition (at least one trip in the window) and "risk 0 when distance is 0" are intended, so I preserved them and flagged them.
- **Docker (Q2):** Single host, Docker Compose v2, Kafka consumers in a group on a topic with at least 2 partitions, and the processor image can be changed to read `DB_PASSWORD_FILE` and touch a health file. Budget is limited, so managed Kafka is not assumed.
- **Airflow (Q3):** The API may or may not support a date parameter (I asked); executor unknown (I asked and covered both cases); the scheduler timezone is UTC.

**Alternatives I considered**
- **Q1:** Fixing skew by salting the join key, or by broadcasting. Rejected as the main fix: pre-aggregating to one row per driver removes the skew at the source and cuts the shuffle by orders of magnitude, so salting would be solving a problem that no longer exists. I kept AQE skew-join as a safety net. I also considered `repartition(n)` on the write instead of removing `coalesce(1)`; AQE coalescing gets the same result with no tuning.
- **Q1:** `mapInPandas` or a UDF for the per-driver score. Rejected: native column expressions are faster and Catalyst can optimise them.
- **Q2:** Kubernetes, Docker Swarm, and a managed container service (ECS Fargate). Chose "stay on Compose, move stateful services to managed" for a 5-person team, with ECS as the next step. I kept Zookeeper rather than switching to KRaft in the same change, because I could not test the KRaft configuration without Docker and did not want to ship an untested change.
- **Q2:** Docker Swarm secrets vs Compose file secrets. Compose file-based secrets work without Swarm and are enough here.
- **Q3:** Writing a fully corrected DAG instead of a review. The question asks for a PR review, so I gave a prioritised review and a sketch of the critical fixes. I also considered making `/tmp` sharing a must-fix unconditionally; I kept it conditional on the executor because I don't know it, and said so.

**AI tools used**
- **Tool:** Kiro (AI coding assistant). **Editor:** Visual Studio Code. See the README for how I worked.
- **What I used it for:** diagnosing the Spark job and rewriting it (Q1), reviewing the Docker Compose file and writing a production version (Q2), and writing the Airflow pull-request review (Q3).
- **How I directed it:** I guided Kiro with prompts, one task at a time, so that it did exactly what each question asks. When its output did not match what I wanted I corrected it with further prompts (for example: go task by task and explain each action; use only the number of tests the question allows; make the code readable for other engineers).
- **My own work:** I read the requirements for this part myself and decided which assumptions to keep (they are listed above). I asked for the code comments, for clarity and readability, and Kiro wrote them. At my request Kiro also installed the tools needed to run and check the work (pyspark, in a local virtual environment).
- **How it was checked:** the rewritten Spark scoring logic gives the same results as the original logic in two local pyspark tests; a script checks the production compose file and finds 32 problems in the original file against none in the new one.
- **Not verified:** the Spark job on real data or S3 (the time estimates are reasoned from the Spark UI table, not measured); the compose file in Docker (Docker is not installed); the Airflow DAG and its review snippet (Airflow is not installed, the snippet was only checked for syntax).
