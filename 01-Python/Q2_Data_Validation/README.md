# Part 1, Question 2 — Data Validation Framework

**Files in this folder**

| File | What it is |
|---|---|
| `q2a_explore_events.py` | 2a: prints every data-quality finding, so each claim can be re-checked. |
| `validator.py` | 2b: the validation framework (rules, severities, report, file handling). |
| `test_validator.py` | 2b: its tests. |

**How to run** (repository root, virtual environment active; see [Setup in the root README](../../README.md#how-to-run-the-checks))

1. The 25 validator tests:

```bash
pytest 01-Python/Q2_Data_Validation -q
```

   Expected: `25 passed`.

2. Q2a: reproduce every data-quality finding from the real files:

```bash
python 01-Python/Q2_Data_Validation/q2a_explore_events.py ~/Downloads/data-engineer-assessment/data/events.json ~/Downloads/data-engineer-assessment/data/trips.json
```

   Key lines to look for: `overlapping event pairs for one driver across two organisations: 46` and `rows whose timestamp is earlier than the previous row's: 482 of 999`.

3. Validate the real file. `--as-of 2022-01-06` tells the validator to treat that date as "today", because the sample data is from January 2022:

```bash
python 01-Python/Q2_Data_Validation/validator.py ~/Downloads/data-engineer-assessment/data/events.json --as-of 2022-01-06
```

   Expected:

```text
VALIDATION REPORT
  total records          : 1000
  PASSED  (accepted)     : 1000
      clean              : 1000
      auto-fixed         : 0
      flagged for review : 0
  FAILED  (rejected)     : 0
  [DATASET] 3 driver_id value(s) appear under more than one organisation_id, e.g. {1001: [101, 102], 1002: [101, 102], 1003: [101, 102]}. Is driver_id unique only within an organisation? If so, never join on driver_id alone.
```

   The `[DATASET]` line is the important finding. It does not reject any record.

4. The same file **without** `--as-of`: all 1000 records are flagged as stale, because they are old compared with today's date. That is the correct behaviour:

```bash
python 01-Python/Q2_Data_Validation/validator.py ~/Downloads/data-engineer-assessment/data/events.json
```


5. A deliberately messy file, to see rejections:

```bash
cat > /tmp/messy.json <<'EOF'
[{"id":1,"timestamp":"2022-01-05T10:00:00.000Z","organisation_id":101,"driver_id":1001,"event_name":"Overspeeding","event_duration":30},
 {"id":1,"timestamp":"2022-01-05T10:00:00.000Z","organisation_id":101,"driver_id":1001,"event_name":"Overspeeding","event_duration":30},
 {"id":3,"timestamp":"not-a-date","organisation_id":101,"driver_id":1002,"event_name":"Overspeeding","event_duration":5},
 {"id":5,"timestamp":"2022-01-05T12:00:00.000Z","organisation_id":101,"driver_id":1002,"event_name":"Overspeeding","event_duration":0},
 null]
EOF
```

```bash
python 01-Python/Q2_Data_Validation/validator.py /tmp/messy.json --as-of 2022-01-06
echo "exit code: $?"
```

   Expected: `total records: 5`, `PASSED: 1`, `FAILED: 4` (a duplicate id, an unparseable timestamp, a zero duration, a record that is not an object), and `exit code: 2`.

Exit codes: `0` = every record accepted, `1` = the file itself is unusable (missing, empty, not JSON), `2` = some records were rejected.

---

### 2a. Data quality issues

I profiled `events.json` with a script, `q2a_explore_events.py`, so every number below can be re-run. First the baseline: the file is structurally clean (1,000 rows, no nulls, no duplicate ids, no duplicate content, four event names, durations 1 to 240, one timestamp format). The problems are in what the data **means**.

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

Code: `validator.py`; tests: `test_validator.py` (25 pass). The file's top comment explains the design, and each rule has a docstring saying what it checks and why it has its severity.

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
