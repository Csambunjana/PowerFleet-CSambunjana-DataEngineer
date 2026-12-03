# Part 3, Question 3 — Airflow DAG Code Review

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

#### ⚠️ Should fix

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
