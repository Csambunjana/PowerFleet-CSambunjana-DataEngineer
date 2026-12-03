# Part 1: Python

Code in this folder: `event_processor_fixed.py`, `test_event_processor.py`, `validation/`, `risk_scores.py`.
Run the tests with `cd part1-python && pytest -q` and `cd validation && pytest -q`.

---

## Question 1: Incident debugging

### 1a. Debugging walk-through

**1. Establish what "wrong" means and when it started.** The report says "zero overspeeding for some organisations since Thursday". The logs I was given start on Friday 2026-04-10, not Thursday, and every run in them already writes 0 rows. So the Thursday run, and the last run that was correct, are missing from the evidence. First action: ask for the Wednesday/Thursday logs and the output files from before the change. A fault that starts on a specific day needs a trigger, and I would look for it in this order: a deploy of the script, a change to the input `events.json` (new producer, schema or casing change), an upgrade of pandas or Python, a config change.

**2. Read the logs for the shape of the failure, not just the errors.** Every run is `[INFO]`, "completed", with no non-zero exit. Within each run:

| Log line | What it tells me |
|---|---|
| `Loaded 1000 events` | Input is present and full-size. Not an ingestion or empty-file problem. |
| `Filtered to overspeeding events: 240 records` | The filter finds data. |
| `Found 2 unique organisations` | Org discovery works. |
| `Wrote 0 rows to ..._101.csv` and `..._102.csv` | Records vanish between "240 filtered" and "written". Both orgs are affected, not "some". |
| `UserWarning: DataFrame is empty after filtering on organisation_id for 101` (only 04-11) | The per-org filter step produced an empty frame. Combined with the previous line, the loss is in the org-filter step. |

So the loss is **after** the filter and **before** the write, which narrows it to the groupby/agg and the per-org selection. Also notable: the job reports success while producing nothing. That is why this ran for days unnoticed.

**3. Check the logs against the code.** This is where I would have to stop and flag a discrepancy. The code I was given has no logging at all, never logs "240 records", and cannot print "Wrote 0 rows" with a timestamp. When I run the supplied code on the supplied `events.json` it does not write 0 rows. It **crashes** with `KeyError: 'organisation_id'` at `agg[agg['organisation_id'] == org_id]`. So the deployed version differs from the file in the repo (or a wrapper does the logging). On a real incident my next step would be `git log` / the deployed image digest to find which version is actually running. For this write-up I treat the supplied code as authoritative for bugs and use the logs for symptoms.

**4. Reproduce locally with the real data.** I loaded `events.json` in pandas:
- `event_name` values are `Overspeeding`, `Harsh Braking`, ... (capitalised, spaces). `(df.event_name == 'overspeeding').sum()` is **0**; `== 'Overspeeding'` is **240**. 240 is exactly the number in the log, so the real data matches the log's filter count and the casing is the first clue.
- Running the script then raises the `KeyError`, which exposes the groupby index bug.
- `organisation_id` is an `int` in the data. If anything upstream hands org ids as strings (config, a DB, a file name) then `agg[...] == "101"` matches nothing and gives exactly the logged symptom (240 filtered, 0 written, empty-frame warning). I cannot prove this from the evidence, so I call it a hypothesis; the fix below makes the type consistent regardless.

**5. Fix, then prove the fix with the failing test first** (see 1c) and add an alert for "0 rows written while the input had overspeeding events".

### 1b. Bugs in `event_processor.py`

| # | Bug | Symptom | Fix |
|---|---|---|---|
| 1 | `df['event_name'] == 'overspeeding'`: data is `Overspeeding`. The comparison is case-sensitive, so the filter matches 0 rows. | Empty reports for every org. This alone yields "0 overspeeding events". | Normalise: `.str.strip().str.lower() == 'overspeeding'`. |
| 2 | `groupby([...]).agg(...)` without `as_index=False` moves `organisation_id`, `driver_id`, `date` into the index. Then `agg['organisation_id']` raises `KeyError`. | Crash, or (in the deployed variant) empty per-org selections and the pandas "empty after filtering" warning. | `groupby(..., as_index=False)`, filter on the column. |
| 3 | `to_csv(filepath, index=False)` on a frame whose keys are in the index drops `driver_id` and `date` from the CSV. | Even if rows were written, the report would have no driver or day, only counts and durations. | Keys as columns (fix 2); `index=False` is then correct. |
| 4 | Org list comes from **all** events (`df['organisation_id']`), the data from overspeeding only. An org with no overspeeding gets a missing/empty file and nothing says so. | Silent zero reports are indistinguishable from "no incidents". | Still emit a header-only file (consumers can rely on the file existing) but log a WARNING for 0 rows. |
| 5 | Org id dtype is not controlled (int in JSON, `str` in file names and any caller comparison). | Equality filters silently match nothing when the types differ. | Cast to `str` once in `load_events`. |
| 6 | `generate_summary_stats` reads `events_df['date']`, which only exists on the local `df` inside `load_and_aggregate_events`. | `KeyError: 'date'` for any caller passing raw events. | Derive `date` inside when missing; use `groupby`. |
| 7 | No `os.makedirs(out_dir)`; no required-column check; relative `'events.json'` path; no exit code or alert on empty output. | First run in a clean environment fails; schema drift produces confusing errors; empty results look like success. | `makedirs(exist_ok=True)`, explicit column check with a clear error, CLI args, WARNING on empty. |
| 8 | `date = timestamp[:10]` takes the UTC date by string slicing and trusts the format. | Not wrong for UTC reports, but wrong if a report is expected per local day (the README says trips must be localised), and a bad string silently becomes a bad date. | `pd.to_datetime(..., utc=True)`. Local-time bucketing is not possible for events because they carry no timezone (see Decision Log). |

Fixed script: `event_processor_fixed.py`. Run against the real data it reports 240 overspeeding events in the aggregates.

### 1c. Tests

`test_event_processor.py` has four unit tests plus one real-data test:

1. `test_overspeeding_is_matched_case_insensitively`: feeds `"Overspeeding"` and asserts the aggregate count is 3 (bug 1).
2. `test_every_org_file_has_rows_and_keeps_driver_and_date`: end-to-end on a tiny file; asserts exact columns, exact values (count 2, total 40, avg 20.0) and that both org files are non-empty (bugs 2, 3, 5).
3. `test_org_without_overspeeding_gets_header_only_file_and_no_crash` (bug 4).
4. `test_summary_stats_works_on_raw_frame` (bug 6).
5. A real-data test (`EVENTS_JSON=... pytest`) asserting the aggregate total equals 240, the number the on-call log already told us.

I ran the same tests against the **original** code: 4 fail (TypeError/KeyError), confirming they would have caught the problems. All pass against the fix.

---

## Question 2: Data validation framework

### 2a. Data quality observations

I profiled `events.json` (1,000 records) before designing rules, because I did not want to guess.

What the data **actually** shows:
- Structurally clean: no nulls, no duplicate `id`, no duplicate content, `event_duration` 1 to 240, all timestamps in one format (`...000Z`), exactly four event names.
- **`driver_id` is not unique to an organisation.** Drivers 1001, 1002 and 1003 each appear under both org 101 and 102 (for example driver 1001: 151 events in 101, 170 in 102). The README says drivers are employed by one organisation. Either `driver_id` is only unique within an org (then every join on `driver_id` alone is wrong, and risk scores would be blended across customers), or the data is mis-attributed. This matters most: it can leak one customer's data into another's report.
- **Data is stale.** All events are 2022-01-01 to 2022-01-05. Anything that computes "last 30 days" relative to now (the Q3 function does) returns nothing. Also, the logs are from April 2026.
- Only 3 drivers and 2 orgs in events, but `trips.json` has 5 drivers and 3 orgs (org 103, drivers 1004 and 1005 have trips but no events). A join would silently drop them, or show them as perfectly safe.
- No timezone or device id on events, so events cannot be localised or traced to a device.
- Event casing: `Overspeeding` here, `overspeeding` in the code (this is the Q1 root cause).

What I would **expect in production** (not present in this sample, so I tested them with synthetic records):
- Missing or null fields, wrong types (`"1001"` strings), unparseable or timezone-less timestamps. These fail or silently mis-bucket downstream.
- Duplicate `id` from device retries. Inflates counts and risk scores.
- `event_duration` zero, negative, or huge (device fault). Skews averages and the `* 0.01` duration term in risk scores.
- Timestamps in the future (clock drift) or very old (replayed or late batches).
- New `event_name` values from firmware updates. In the risk formula an unknown name gets weight 0, i.e. it silently counts as safe.

### 2b. Framework

`validation/validator.py` (CLI + library), tests in `validation/test_validator.py` (19 pass).

**Severity model**

| Severity | Meaning | Rules |
|---|---|---|
| `REJECT` | Unusable. Dropped from clean output, listed in report. | not an object; missing or null required field; wrong type (ids not int, duration not number); unparseable timestamp; timestamp more than 5 min in the future; `event_duration <= 0` or NaN; duplicate `id` (second occurrence). |
| `AUTOFIX` | Lossless, unambiguous repair. Original value is recorded in the report. | numeric strings to int (`"1001"` -> 1001); event-name case/whitespace to canonical spelling. |
| `FLAG` | Kept, but a human or a downstream owner should look. | timestamp older than 30 days; `event_duration > 3600s`; unknown `event_name`. |
| Dataset-level | Reported, never rejects a single row. | `driver_id` under more than one org; reject rate above 5% (suggests an upstream fault and the batch should probably fail). |

**Justification of "clean".** The business did not define it, so I defined it by what breaks downstream: a record is clean if it can be correctly attributed (org, driver), placed in time, and counted once. Anything that breaks one of those three is rejected. Things that are merely suspicious are flagged, because rejecting valid data from a safety system is worse than letting a human review it (a missing harsh-braking event hides a risky driver).

**Report.** Console text and optional JSON (`--out`): totals; passed clean / auto-fixed / flagged / rejected; counts by severity and rule; dataset-level findings; the first 10 rejected records with reasons. `--clean` writes accepted records.

**File handling.** Missing file, a directory, unreadable/non-UTF-8, empty or whitespace-only, invalid JSON (with line and column), top level not an array, and an empty array each produce a specific message and exit code 1. Rejected records give exit code 2, so Airflow can distinguish "bad file" from "bad rows".

**Result on the real file:** 1000 records, 0 rejected, 0 auto-fixed, 1000 flagged `stale_timestamp` (the data is from 2022, which is correct behaviour when run today), plus the dataset-level driver/org finding.

Known limitations: it loads the whole file in memory (fine for hourly files, see Q3c for what to do otherwise); `now` is injectable in `validate()` but there is no CLI flag for it.

### 2c. Rules I deliberately did not implement

- **Org/driver referential integrity** (does the driver belong to this org?): no reference data was provided, and guessing would reject valid records. I report the ambiguity at dataset level instead.
- **Cross-file checks with `trips.json`** (event during a trip, driver has trips): events can arrive without a trip record, and the join keys are unclear. A good *later* rule once the data owners confirm the relationship.
- **Statistical outliers per driver or org** (z-scores on duration, event-rate spikes): need history and tuning; false positives would train people to ignore the report.
- **Per-event-type duration ranges** (e.g. harsh braking should be under 10 s): I do not know the units or the device spec. The single 3600 s cap is a guard against faults, not a business rule.
- **Event id gaps / sequence checks:** ids look like synthetic 0..999 here; in production they are likely UUIDs or non-contiguous.
- **Schema evolution / unknown extra fields:** extra fields pass through untouched. I would not reject on them, because producers add fields before consumers are ready.
- **Rejecting unknown `event_name`:** flagged instead, so new firmware does not cause data loss.

---

## Question 3: Performance optimisation

### 3a. Profile

Let N = events, D = distinct drivers.

- Loop 1 (drivers set): O(N).
- **Loop 2 is the bottleneck: for each driver (D iterations) it scans every event (N iterations)** to find that driver's events: **O(D x N)**. At 5,000 drivers x 100,000 events that is **500 million** loop iterations, each doing a dict lookup and a comparison, in pure Python.
- Inside that scan, only matching events (about N/D each) pay for `datetime.fromisoformat` + `rstrip('Z')`, so parsing is O(N) in total. It is not the main cost but allocates a datetime per event.
- The scoring loop and daily-breakdown loop iterate each driver's events twice more: O(N) total. The same event is also looked up in `risk_weights` twice, and `event_duration * 0.01` is computed twice.
- `json.load` of the whole file: O(N) time and memory, unavoidable here.
- `datetime.now()` is called once (fine).
- Memory: `events` + per-driver `driver_events` lists (references, cheap).

So the entire problem is the per-driver rescan. Everything else is linear. Measured: 20k events / 500 drivers takes 0.54 s; at the target size (100k events / 5,000 drivers, 50x more driver-event pairs) the original takes **22 s** on this machine, which is already over the 10 s budget and grows quadratically with fleet size.

### 3b. Rewrite (`risk_scores.py`)

Optimisations:
1. **One pass, grouped by driver using dicts** (`totals`, `counts`, `daily`). This removes the D x N term: O(N).
2. **Parse each timestamp once**, only for the window check; `ts[:-1]` instead of `rstrip` (cheap, and `rstrip('Z')` would also strip several Zs).
3. **Compute each event's score once** (`weight + duration * 0.01`) and add it to both the total and the daily bucket. The original added weight and duration separately to the total. Same value except for float rounding; I verify equivalence with a tolerance and the output is rounded to 2 dp as before.
4. **Load once** (`load_events`) and pass the list in, so callers can reuse it and tests do not need files.
5. **Preserved behaviour on purpose:** every driver appears in the output even with zero in-window events; unknown event names score 0 weight but still add the duration term; `highest_risk_day` ties go to the first day seen (insertion order follows event order, as before); `now` is injectable so results are reproducible.

Results (`python risk_scores.py`):
- 20k events / 500 drivers: original 0.54 s, optimised 0.015 s, outputs equivalent.
- **100k events / 5,000 drivers: original 22 s, optimised 0.11 s** (target was under 10 s), outputs equivalent.
- On the real `events.json` with a fixed `now` of 2022-01-06: outputs equivalent.

If it needed to go further I would use pandas (`groupby`) or Polars, but at 0.11 s the extra dependency buys nothing.

One pre-existing issue I preserved rather than silently changing: the timestamps are UTC but are compared with `datetime.now()` in **local** time. In production this should be `datetime.now(timezone.utc)`.

### 3c. Lambda: 512 MB, 60 s, 500 MB input on S3

Why the in-memory approach breaks: `json.load` on a 500 MB JSON array builds Python objects. Each event dict with 6 keys and strings is around 500 bytes to 1 KB, so 500 MB of text becomes several GB of heap. That is 5 to 10x the 512 MB limit, so it gets OOM-killed. The streaming step is the problem, not the arithmetic. Also, downloading 500 MB and parsing JSON with the stdlib in under 60 s is marginal, even if memory were available.

Changes:
1. **Stream, do not load.** Read the S3 object as a stream (`get_object()['Body']`) and parse incrementally (`ijson`, or require **JSON Lines** so it is `for line in body.iter_lines()`). The aggregate state is only per-driver counters and daily dicts: O(D x days) not O(N). For 5,000 drivers x 30 days that is a few MB. That fits easily.
2. **Change the input format.** Ask the producer for JSON Lines or, better, **Parquet** (columnar, compressed, around 10x smaller; read only the 4 columns needed with `pyarrow` row-group by row-group). This is the single biggest win and a cheap request to the producer.
3. **Do not wait for the timeout:** if one invocation cannot finish 500 MB in 60 s, split the work: S3 byte-range reads (`Range: bytes=...`) or partition the file by hour/day upstream so each Lambda handles one partition and a second step merges partial aggregates (sum of totals and counts is associative, so merging is trivial). Fan out with Step Functions Map or SQS.
4. **If it keeps growing:** Lambda is the wrong tool. Move to Glue/EMR Serverless/Spark or an ECS Fargate task (up to 120 GB memory, no 15-minute cap), or run it incrementally (only compute the new day and keep a rolling aggregate table in DynamoDB/Postgres) so the full 30-day recomputation disappears.
5. **Operational:** raise memory (Lambda CPU scales with memory, 1.5-3 GB may be cheaper than the retries), use `/tmp` only if streaming is not possible, make the handler idempotent on S3 key, alert on timeouts.

My recommendation: Parquet or JSONL + streaming + incremental daily aggregates. The 500 MB file should not need recomputing every run.

---

## Decision Log (Part 1)

**Assumptions**
- The supplied `event_processor.py` is the authority on bugs; the logs describe symptoms. They do not match exactly (the code crashes with `KeyError` and has no logging), which I flag in 1a instead of papering over it.
- Reports are by **UTC date** because events have no timezone. If the business wants local-day reports, events need a device or driver timezone (trips have one, events do not). I did not invent a mapping.
- `event_duration` is in seconds (not stated).
- "Thursday" in the incident text vs Friday in the first log entry: treated as missing logs rather than an error.
- Python 3.9+ and pandas; verified on Python 3.14 / pandas 3.0.

**Alternatives considered**
- Q1: fixing only the string comparison. Rejected, since the script still crashes on the groupby index.
- Q1: raising an exception on empty per-org results. I chose WARNING plus an empty file, because "no overspeeding for this org today" is legitimate, and I want downstream readers to always find a file.
- Q2: using pydantic / pandera / Great Expectations. They are good, but a small dependency-free framework is easier to review in an assessment and makes the severity model explicit. In production I would likely adopt pandera or GX for the schema part.
- Q2: rejecting stale and unknown-event records. Chose FLAG to avoid losing safety data.
- Q3: pandas groupby or Polars. Pure-Python single pass was already 0.11 s and had no dependencies.

**AI tools used**
- **IDE: Visual Studio Code**, for reviewing and editing the files and running pytest. The Kiro AI assistant ran the code against the real `data/` files, which let me check claims (for example the 240 overspeeding events and the timings) by running them instead of estimating.
- Kiro (AI agent) read the assessment files, ran the code against the real data, drafted the fixed script, the tests, the validator and this write-up, and I reviewed the results. All numbers quoted here (240 events, 0.54 s, 0.11 s, 4 failing tests on the original) come from commands that were actually run.
- *(Edit this line to describe your own usage accurately before submitting.)*
