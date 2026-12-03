# Part 1: Python

Code, one folder or file per question:

| Question | Where | Run |
|---|---|---|
| Q1b, Q1c | `q1_incident_debugging/event_processor_fixed.py`, `q1_incident_debugging/test_event_processor.py` | `cd q1_incident_debugging && pytest -q` |
| Q2a | `q2_data_validation/q2a_explore_events.py` | `python q2a_explore_events.py events.json trips.json` |
| Q2b | `q2_data_validation/validator.py`, `q2_data_validation/test_validator.py` | `cd q2_data_validation && pytest -q` |
| Q3b | `q3_performance/risk_scores.py`, `test_risk_scores.py`, `benchmark_risk_scores.py` | `cd q3_performance && pytest -q && python benchmark_risk_scores.py` |

The Q1 code carries its own explanation as comments. Read `event_processor_fixed.py` top to bottom; each bug is marked `BUG n` where it is fixed.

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

Fixed script: `q1_incident_debugging/event_processor_fixed.py`. The same numbering is used in the code comments.

| # | The bug | Symptom (link to the report) | Fix | How sure I am |
|---|---|---|---|---|
| 1 | The filter is `event_name == 'overspeeding'`, but the data says `Overspeeding`. | The filter matches **0** rows, so every report is empty. This alone explains "zero overspeeding events". | Compare `.str.strip().str.lower()`. | **Verified:** 0 matches vs 240 in `events.json`. |
| 2 | `groupby([...]).agg(...)` moves `organisation_id`, `driver_id` and `date` into the **index**. The code then reads `agg['organisation_id']` as a column and writes with `index=False`. | The supplied code raises `KeyError: 'organisation_id'`. Even if it did not, `index=False` would drop `driver_id` and `date` from the CSV. | `groupby(..., as_index=False)`. | **Verified:** I reproduced the crash. |
| 3 | `organisation_id` has no controlled type (an int in the JSON, text in file names or in any caller). | A comparison such as `col == "101"` on an int column silently matches nothing: "240 filtered, 0 written, empty-frame warning", which is what the logs show. | Cast to text once, in `load_events`. | **Hypothesis.** It fits the logs but I cannot prove it from the files supplied. |
| 4 | The org list comes from **all** events, but the data comes from overspeeding only, and a 0-row result is logged like any other. | An org with no overspeeding gets an empty file and no signal, so a real failure looks like "no incidents". | Still write a header-only file, but log a WARNING when it is empty. | Design flaw; the original's behaviour is clear from the code. |
| 5 | `generate_summary_stats` reads `events_df['date']`, a column that exists only inside the other function. | `KeyError: 'date'` for any caller that passes raw events. | Derive `date` when it is missing. | **Verified:** the test fails on the original. |
| 6 | No `os.makedirs`, no check for required columns, hard-coded `events.json` and `output/`. | Fails on a clean machine; a schema change gives a confusing pandas error. | `makedirs(exist_ok=True)`, an explicit column check with a clear error, command-line arguments. | Minor but real. |

**Design note (not counted as a bug).** The report date is the UTC date from the timestamp. Events carry no timezone, so a local-day report cannot be produced from this file. Trips have a timezone and events do not. I left it as UTC and would ask the business whether local days are needed.

**Behaviour changes to be aware of:** the output CSVs now contain `driver_id` and `date`; organisation ids are text; logging replaces `print`.

**Check on the real data:** `python event_processor_fixed.py events.json out/` reports 240 overspeeding events, in 30 aggregate rows across the two organisations, matching the 240 in the production log.

### 1c. Unit tests

`q1_incident_debugging/test_event_processor.py` has **three** tests, as the question asks. Each uses tiny hand-checkable data and end to end.

| Test | Catches | What it asserts |
|---|---|---|
| `test_overspeeding_report_is_correct_for_every_org` (run for int ids **and** text ids) | Bugs 1, 2, 3 | Both orgs get non-empty reports; org 101's row is exactly driver 1, 2022-01-01, count 2, total 40, mean 20.0; the harsh-braking event is not counted. |
| `test_org_without_overspeeding_is_reported_not_lost` | Bugs 4, 6 | An org with no overspeeding gets a header-only file; the output folder is created; other orgs are unaffected. |
| `test_summary_stats_accepts_raw_events` | Bug 5 | `generate_summary_stats` works on raw events and returns the right counts and date range. |

Evidence that they would have caught the bugs: the tests only call functions that exist in both versions, so the same file runs against the original. On the **fixed** script all pass (3 tests, shown as 4 results because the first test runs twice). On the **original**, all 4 fail with `KeyError`. Command: `EVENT_PROCESSOR_MODULE=event_processor pytest -q` with the original copied next to the test.

---

## Question 2: Data validation framework

### 2a. Data quality issues

I profiled `events.json` with a script, `q2_data_validation/q2a_explore_events.py`, so every number below can be re-run. First the baseline: the file is structurally clean (1,000 rows, no nulls, no duplicate ids, no duplicate content, four event names, durations 1 to 240, one timestamp format). The problems are in what the data **means**.

**Observed in the file**

| # | Issue | Evidence (from the script) | Why it matters |
|---|---|---|---|
| 1 | **`driver_id` is not unique to an organisation.** | Drivers 1001, 1002 and 1003 each appear in both org 101 and org 102 (for example driver 1001: 151 events in 101, 170 in 102). | The README says a driver is employed by one organisation. Any join or risk score keyed on `driver_id` alone mixes two customers' data, which is both wrong and a privacy problem. |
| 2 | **The same driver is in two organisations at the same time.** | 46 pairs of events, for one driver, in different organisations, whose time intervals (timestamp to timestamp + duration) overlap. | A person cannot drive for two customers at once, so this supports issue 1: the ids probably are only unique within an organisation. It turns a suspicion into evidence. |
| 3 | **The data is old.** | 2022-01-01 to 2022-01-05, about 1,800 days before the day I ran it. The production logs in the brief are from 2026. | Anything that means "the last 30 days" (the Q3 function) returns nothing on this file. A validator must decide whether old is an error. I chose to flag it. |
| 4 | **Events lack a timezone, a device id and an arrival time.** | The only columns are `id`, `timestamp`, `organisation_id`, `driver_id`, `event_name`, `event_duration`. | Events cannot be localised (trips can), traced to a device, or checked for delivery delay. |
| 5 | **Rows are not in time order.** | 482 of 999 rows have a timestamp earlier than the row before. | Code that assumes a sorted file (rolling windows, "latest event") would be wrong. Always sort explicitly. |
| 6 | **Events and trips disagree about who exists.** | Trips have org 103 and drivers 1004 and 1005, which never appear in events. Nine (org, driver) pairs are only in trips. | An inner join silently drops them, and a driver with trips and no events looks perfectly safe. |

**Expected in production (not in this sample, so tested with synthetic records instead):** missing or null fields and wrong types (`"1001"` as text) break grouping and sums; unparseable or future timestamps put an event on the wrong day or in no window; duplicate `id`s from device retries inflate counts and risk scores; zero, negative or huge durations skew averages and the `duration * 0.01` term in the risk formula; new `event_name` values from a firmware update get a risk weight of 0, so they silently count as "safe"; truncated or invalid JSON, and empty files, from interrupted uploads.

### 2b. The framework

Code: `q2_data_validation/validator.py`; tests: `test_validator.py` (25 pass). The file's top comment explains the design, and each rule has a docstring saying what it checks and why it has its severity.

**What "clean" means (my definition).** A record is clean if we can *attribute* it (organisation and driver, as integers), *place it in time* (a parseable timestamp, not in the future), *count it once* (id not seen before) and *trust its numbers* (a positive duration). These four are what the reports depend on. A record that fails one would corrupt a report silently, so it is rejected. Anything merely suspicious is kept and flagged, because dropping a real safety event is worse than showing a human a doubtful one.

**Rules and severities**

| Severity | Rule | Reason |
|---|---|---|
| **REJECT** | Not a JSON object; a required field missing or null | Cannot attribute or place it. |
| | `id`, `organisation_id` or `driver_id` not an integer (booleans do not count); duration not a number | Grouping and sums break. |
| | Unparseable timestamp; timestamp more than 5 minutes in the future | Cannot place it, or a device clock fault. |
| | Duration zero, negative or NaN | No meaning; distorts averages. |
| | Repeated `id` (first one kept) | Device retries would double-count. |
| **AUTOFIX** | `"1001"` becomes `1001` | Lossless and unambiguous. |
| | `" overspeeding "` or `"HARSH BRAKING"` becomes the canonical name | Only case and spaces are repaired, never a guessed word. This is the Q1 bug class. |
| **FLAG** | Timestamp older than 30 days | Late data or a replay; real events. |
| | Duration over 3,600 s | Probably a stuck sensor, but a human decides. |
| | Unknown `event_name` | New firmware may add types; rejecting would lose real events. |
| **Dataset level** | A `driver_id` under more than one organisation | Reported, never rejects (issues 1 and 2). |
| | Reject rate above 5% | Probably an upstream fault; consider failing the whole batch. |

**Design points worth knowing**
- **Two stages.** Structural rules (is it an object, are the fields present) run first; content rules run only if those pass, so they never see malformed input.
- **Order matters.** Auto-fixes run before the type and range checks so those see the repaired values.
- **No side effects.** Rules work on a copy, so the original record is still there to show in a rejection and the caller's data is never modified.
- **Extensible.** A new rule is one function added to a list.

**The report** (`--out` writes JSON): total records; how many passed (clean, auto-fixed, flagged) and how many failed; findings by severity and rule; dataset-level findings; and the first rejections with the reason for each. An example from a deliberately messy file:

```
  total records          : 8
  PASSED  (accepted)     : 3   (clean 1, auto-fixed 1, flagged 1)
  FAILED  (rejected)     : 5
  [REJECT] bad_timestamp: 1, duplicate_id: 1, missing_field: 1, non_positive_duration: 1, not_an_object: 1
  rejected #3: cannot parse timestamp 'not-a-date'
  [DATASET] reject rate 62.5% is above 5%: probably an upstream fault, consider failing the whole batch.
```

**Missing, empty or invalid input** each give a specific message and exit code 1 (never a traceback): file not found, not a file, unreadable, empty or whitespace only, invalid JSON (with line and column), top level not an array, empty array. Rejected records give exit code 2, so a scheduler can tell "bad file" from "bad rows".

**Result on the real file:** 1,000 records, 0 rejected. Run today, all 1,000 are flagged stale because the data is from 2022. With `--as-of 2022-01-06` all 1,000 are clean. The dataset-level finding about drivers in two organisations is reported either way.

**Checks I ran:** 25 tests pass. I also broke one rule on purpose (the NaN check) in a temporary copy and confirmed a test failed, so the tests are not empty. Counting regression: an earlier version computed "clean" in a way that gave the wrong number for a record that was both auto-fixed and flagged; `test_counts_are_consistent_...` covers it.

**Limitations:** the whole file is read into memory (fine for hourly files; Q3c covers larger ones); the severity limits (30 days, 3,600 s, 5%) are my judgement and are constants at the top of the file for the business to change.

### 2c. Rules I deliberately did not implement

- **Organisation and driver referential integrity** (does this driver belong to this organisation?). No reference data was provided. Guessing would reject valid records. Issues 1 and 2 are reported at dataset level instead, and need an answer from the data owner.
- **Cross-checks with `trips.json`** (an event should fall inside a trip; the driver should have trips). Events can legitimately arrive without a trip, and the join keys are unclear (issue 6). A good later rule once the relationship is confirmed.
- **Duplicates by content** (same org, driver, type and timestamp, with a different id). I cannot tell a retry from two real events. There are none in the sample, and a wrong guess would delete a real event.
- **Statistical outliers** (per-driver or per-organisation rates and durations). Needs history and tuning, and false alarms teach people to ignore the report.
- **Per-event-type duration limits** (for example harsh braking under 10 s). I do not know the units or the device specification. The single 3,600 s limit guards against faults, not against business rules.
- **Id gaps or sequence checks.** The ids here look synthetic (0 to 999); in production they may be UUIDs.
- **Rejecting unknown extra fields.** Producers add fields before consumers are ready; passing them through is safer.
- **Rejecting unknown event names.** Flagged instead, so a new firmware type does not lose data.
- **Row order.** Not validated, because the file is allowed to be unsorted (issue 5). Consumers must sort.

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

**Overall complexity: O(N + D x N + N) = O(D x N).** Since D can be as large as N (every event from a different driver), the worst case is O(N^2), but the realistic case here is D x N = 5,000 x 100,000 = 500 million comparisons. Everything else in the function is linear, so the entire problem is the per-driver rescan.

**Measured** (`benchmark_risk_scores.py`, synthetic data, this laptop): 20k events and 500 drivers take about 0.4 to 0.55 s. At the target size (100k events, 5,000 drivers) the original takes **about 21 to 24 s**, which is over the 10 s budget. Going from the small case to the target multiplies D x N by 50, and the time rose by about the same factor, which is the signature of the quadratic term.

### 3b. Rewrite

Code: `q3_performance/risk_scores.py`. The function keeps its **original signature** (`calculate_rolling_risk_scores(events_file, window_days=30)`) and output format, so it is a drop-in replacement. The only addition is an optional `now` argument, because the original called `datetime.now()` internally, which made it impossible to test or reproduce. It defaults to `datetime.now()`, so existing callers are unaffected. The module docstring and the comments next to each optimisation explain the changes.

**The optimisations, and what each is actually worth** (measured in `benchmark_risk_scores.py`, 100,000 events / 5,000 drivers):

| # | Change | Effect |
|---|---|---|
| 1 | **One pass over the events, accumulating into per-driver dictionaries** (`totals`, `counts`, `daily`). A driver's numbers are updated as its events go by, so we never search for them. | **This is the whole win.** It removes the D x N term: about 24 s becomes about 0.12 s (roughly 200 times faster). I timed a version with only this change (`grouped_only`) and it already accounts for essentially all of the improvement. |
| 2 | Look up `RISK_WEIGHTS.get` and `datetime.fromisoformat` once, outside the loop. | Micro-optimisation. Not measurable at this size (0.122 s with only change 1, 0.117 s with all three, which is within noise). |
| 3 | Compute each event's weight and duration score once and use it for both the total and the daily breakdown (the original recomputed them in two loops). | Minor, within noise at this size. The two additions to the total stay separate and in the original order, so the result is identical. |

I am reporting 2 and 3 as minor on purpose. The first draft of this answer listed "parse each timestamp once" as an optimisation, but the original already parsed each event once, so that was not a real change and I removed it.

**Behaviour deliberately preserved**, so the output is identical and not just close: every driver in the file appears in the output even with no events in the window; an event name with no weight (for example `Tailgating`) adds weight 0 but still adds its duration term; events are added in file order with the same arithmetic, so the floating-point totals are bit-identical; and on a tie for `highest_risk_day` the day seen first wins.

**Evidence of correctness:**
- `test_risk_scores.py` (8 tests) compares the rewrite with the original using `==`, not a tolerance, on random data with three seeds, and on targeted cases: a driver with no events in the window, an unweighted event name, a tie for highest day, the inclusive window boundary, and the pure `score_events` function.
- Identical results on the real `events.json` (with `now` fixed at 2022-01-06, since the file is old) and on both synthetic sizes.

**Results:**

| Size | Original | Rewrite (scoring only) | Rewrite (file read + scoring) |
|---|---|---|---|
| 20k events, 500 drivers | 0.4 to 0.55 s | about 0.01 s | about 0.04 s |
| **100k events, 5,000 drivers** | **about 21 to 24 s** | **about 0.12 s** | **about 0.2 to 0.5 s** |

The target was under 10 s, and it is met with a wide margin. End to end, most of what remains is reading and parsing the JSON file, and that figure varies a little from run to run. If it needed to go faster I would use pandas or Polars, but at this speed an extra dependency buys nothing.

**One existing issue I kept rather than silently change:** timestamps are UTC but are compared with `datetime.now()`, which is local time. In production it should be `datetime.now(timezone.utc)`. I would raise it with the team before changing behaviour.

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
- The code is written for Python 3.9+ and pandas, but I only ran it on Python 3.14 with pandas 3.0, so 3.9 compatibility is untested.

**Alternatives considered**
- Q1: fixing only the string comparison. Rejected, since the script still crashes on the groupby index.
- Q1: raising an exception on empty per-org results. I chose WARNING plus an empty file, because "no overspeeding for this org today" is legitimate, and I want downstream readers to always find a file.
- Q2: using pydantic / pandera / Great Expectations. They are good, but a small dependency-free framework is easier to review in an assessment and makes the severity model explicit. In production I would likely adopt pandera or GX for the schema part.
- Q2: rejecting stale and unknown-event records. Chose FLAG to avoid losing safety data.
- Q3: pandas groupby or Polars. A pure-Python single pass already runs in about 0.12 s at the target size and has no dependencies.
- Q3: changing the function signature to take a list of events. Rejected because the brief says to rewrite the function and keep the output; I kept the original signature and added only an optional `now`.

**AI tools used**
- **Tool:** Kiro (AI coding assistant). **Editor:** Visual Studio Code. See the README for how I worked.
- **What I used it for:** debugging the event processor and writing the fixed script and its three tests (Q1); designing the validation framework and tests, and profiling `events.json` (Q2); rewriting the risk-score function and benchmarking it against the original (Q3).
- **How I directed it:** I guided Kiro with prompts, one task at a time, so that it did exactly what each question asks. When its output did not match what I wanted I corrected it with further prompts (for example: go task by task and explain each action; use only the number of tests the question allows; make the code readable for other engineers).
- **My own work:** I read the requirements for this part myself and decided which assumptions to keep (they are listed above). I asked for the code comments, for clarity and readability, and Kiro wrote them. At my request Kiro also installed the tools needed to run and check the work (pytest, in a local virtual environment).
- **How it was checked:** the fixed script and tests were run against the real `events.json` (240 overspeeding events); the same tests fail on the original script; the validator was run on the real file and on a deliberately broken one; the rewrite gives results identical to the original, 0.12 s against about 24 s at 100,000 events and 5,000 drivers. 37 tests pass.
- **Not verified:** Python 3.9 compatibility (only Python 3.14 was run), and the explanation that organisation ids of different types caused the zero-row logs, which I could only label as a hypothesis.
