# Part 3: Infrastructure

Each question has its own folder, with the written answer and any code next to it.

| Question | Answer | Code and how to run it |
|---|---|---|
| **Q1 — PySpark Job Debugging** | [`Q1_PySpark_Job_Debugging/README.md`](Q1_PySpark_Job_Debugging/README.md): 1a diagnosis, 1b rewrite, 1c 100M-trip plan | `Q1_PySpark_Job_Debugging/spark_job_fixed.py`. Tests: `pytest 03-Infrastructure/Q1_PySpark_Job_Debugging -q` (needs Java and pyspark; expect 2 passed) |
| **Q2 — Docker for Production** | [`Q2_Docker_For_Production/README.md`](Q2_Docker_For_Production/README.md): 2a issues, 2b corrected file, 2c Compose vs Kubernetes | `Q2_Docker_For_Production/docker-compose.prod.yml`. Static check: `python 03-Infrastructure/Q2_Docker_For_Production/check_compose.py` (Docker is not needed; expect OK) |
| **Q3 — Airflow DAG Code Review** | [`Q3_Airflow_DAG_Code_Review/README.md`](Q3_Airflow_DAG_Code_Review/README.md): 3a the PR review (🚫 / ⚠️ / 💡), 3b the reply to the junior engineer | Review only, as the question asks. The review contains a short code sketch of the main fixes. |

Run commands are from the repository root (setup in the [root README](../README.md#how-to-run-the-checks)). What was and was not run is stated at the top of each question's file.

---

## Decision Log

**Assumptions I made**
- **Cloud and tooling:** AWS-style environment (S3 appears in the Spark job; ECS and RDS/MSK are my examples). Nothing in the assessment states a provider. Airflow 2.x with the Postgres and Slack providers available. The version is inferred from the DAG itself: it uses `schedule_interval` and the 2.x import path `airflow.operators.python`; `schedule_interval` was removed in Airflow 3, and the `schedule=` rename I suggest needs 2.4 or later. Spark 3.2+ (AQE on by default).
- **Spark (Q1):** The Spark UI table is accurate for the job in the repo even though it shows a join the code does not contain. I confirmed with `grep` that `spark_job.py` has no join at all. I assumed the 47x skew comes from a hot or `NULL` `driver_id`, and wrote how to check it. The skew arithmetic also assumes that a stage lasts as long as its slowest task and that a task 47 times slower holds about 47 times more data. The 2.9 GB figure is 47 times the *average* partition (61.5 MB), so it is an upper estimate: when data is skewed the median partition is smaller than the average. The stage times add to 3 h 45 min, not the "over 4 hours" in the brief; I assume the rest is scheduling gaps that the table does not show. `trip_date` is a UTC date. The "active driver" definition (at least one trip in the window) and "risk 0 when distance is 0" are intended, so I preserved them and flagged them.
- **Docker (Q2):** Single host, Docker Compose v2, Kafka consumers in a group on a topic with at least 2 partitions, and the processor image can be changed to read `DB_PASSWORD_FILE` and touch a health file. Budget is limited, so managed Kafka is not assumed. An `init.sql` exists next to the compose file (the original assumed it too), and `registry.example.com/fleet/event-processor` is a placeholder for the real image. **The Kafka topic is created once by hand:** I turned automatic topic creation off and did not add a creation step, so without it the processor has no topic to read. The command is in the compose file's header and has not been run.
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
