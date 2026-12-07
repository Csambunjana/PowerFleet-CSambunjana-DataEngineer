# Part 1, Question 1 — Incident Debugging

**Files in this folder**

| File | What it is |
|---|---|
| `event_processor_fixed.py` | 1b: the corrected script. Each bug is marked `BUG n` where it is fixed. |
| `test_event_processor.py` | 1c: the three unit tests. |

**How to run** (repository root, virtual environment active; see [Setup in the root README](../../README.md#how-to-run-the-checks))

1. The three tests, against the fixed script:

```bash
pytest 01-Python/Q1_Incident_Debugging -q
```

   Expected: `4 passed` (three tests; the first runs twice, once with integer ids and once with text ids).

2. The fixed script on the real data:

```bash
python 01-Python/Q1_Incident_Debugging/event_processor_fixed.py ~/Downloads/data-engineer-assessment/data/events.json /tmp/overspeeding_reports
```

   Expected:

```text
[INFO] Loaded 1000 events; 240 overspeeding; 30 aggregate rows
[INFO] Wrote 15 rows to /tmp/overspeeding_reports/overspeeding_report_101.csv
[INFO] Wrote 15 rows to /tmp/overspeeding_reports/overspeeding_report_102.csv
```

   (Each line also starts with a timestamp.) The 240 matches the production log. The reports are in `/tmp/overspeeding_reports/`.

3. Prove the same tests fail on the **original** script:

```bash
mkdir -p /tmp/q1_original
cp ~/Downloads/data-engineer-assessment/assessment/resources/event_processor.py /tmp/q1_original/
cp 01-Python/Q1_Incident_Debugging/test_event_processor.py /tmp/q1_original/
(cd /tmp/q1_original && EVENT_PROCESSOR_MODULE=event_processor python -m pytest -q -p no:cacheprovider)
```

   Expected: `4 failed` (`KeyError: 'organisation_id'` and `KeyError: 'date'`). `EVENT_PROCESSOR_MODULE` tells the tests which script to load; the default is the fixed one.

---

### 1a. Debugging walk-through

**1. Establish what "wrong" means and when it started.** The report says "zero overspeeding for some organisations since Thursday". The logs I was given are four runs, Friday 2026-04-10 to Monday 2026-04-13, all at 02:00. If the job reports the previous day (nothing in the code confirms it), the Friday run is Thursday's report, which fits "Thursday through Sunday" with nothing missing. Every one of the four already writes 0 rows, so there is no good run in the evidence to compare against. First action: ask for the last logs and output files from before the change (the Wednesday report), and confirm which day each run covers. A fault that starts on a specific day needs a trigger, and I would look for it in this order: a deploy of the script, a change to the input `events.json` (new producer, schema or casing change), an upgrade of pandas or Python, a config change.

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

Fixed script: `event_processor_fixed.py`. The same numbering is used in the code comments.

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

**Check on the real data** (step 2 under *How to run* above): the fixed script reports 240 overspeeding events, in 30 aggregate rows across the two organisations, matching the 240 in the production log.

### 1c. Unit tests

`test_event_processor.py` has **three** tests, as the question asks. Each uses tiny hand-checkable data and end to end.

| Test | Catches | What it asserts |
|---|---|---|
| `test_overspeeding_report_is_correct_for_every_org` (run for int ids **and** text ids) | Bugs 1, 2, 3 | Both orgs get non-empty reports; org 101's row is exactly driver 1, 2022-01-01, count 2, total 40, mean 20.0; the harsh-braking event is not counted. |
| `test_org_without_overspeeding_is_reported_not_lost` | Bugs 4, 6 | An org with no overspeeding gets a header-only file; the output folder is created; other orgs are unaffected. |
| `test_summary_stats_accepts_raw_events` | Bug 5 | `generate_summary_stats` works on raw events and returns the right counts and date range. |

Evidence that they would have caught the bugs: the tests only call functions that exist in both versions, so the same file runs against the original. On the **fixed** script all pass (3 tests, shown as 4 results because the first test runs twice). On the **original**, all 4 fail with `KeyError`. Step 3 under *How to run* above gives the exact commands.
