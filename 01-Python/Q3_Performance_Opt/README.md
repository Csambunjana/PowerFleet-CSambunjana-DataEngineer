# Part 1, Question 3 — Performance Optimisation

**Files in this folder**

| File | What it is |
|---|---|
| `risk_scores.py` | 3b: the original function and the optimised rewrite (same signature and output). |
| `test_risk_scores.py` | 3b: proves the rewrite gives identical results. |
| `benchmark_risk_scores.py` | 3b: timings, including what each optimisation is worth. |

**How to run** (repository root, virtual environment active; see [Setup in the root README](../../README.md#how-to-run-the-checks))

1. The 8 equivalence tests (the rewrite must give exactly the same output as the original):

```bash
pytest 01-Python/Q3_Performance_Opt -q
```

   Expected: `8 passed`.

2. The benchmark on synthetic data (about 30 seconds, because the original function is slow):

```bash
python 01-Python/Q3_Performance_Opt/benchmark_risk_scores.py
```

   Expected: a block like the one below. **Your times will differ; the pattern is what matters:** the original takes about 20 s for 100,000 events, the rewrite well under a second, and both `identical to original` flags say `True`.

```text
20,000 events, 500 drivers
  original (reads file + scores)            0.421 s
  grouped_only (scoring only)               0.012 s   <- optimisation 1
  optimised score_events (scoring only)     0.010 s   <- optimisations 1+2+3
  optimised function (reads file + scores)  0.033 s   <- what a caller sees
  identical to original: grouped_only=True  optimised=True

100,000 events, 5,000 drivers
  original (reads file + scores)           20.150 s
  grouped_only (scoring only)               0.088 s   <- optimisation 1
  optimised score_events (scoring only)     0.060 s   <- optimisations 1+2+3
  optimised function (reads file + scores)  0.183 s   <- what a caller sees
  identical to original: grouped_only=True  optimised=True
```

3. The same, plus a check that the rewrite matches the original on the **real** `events.json`:

```bash
python 01-Python/Q3_Performance_Opt/benchmark_risk_scores.py ~/Downloads/data-engineer-assessment/data/events.json
```

   The first line should be `real file ...events.json: identical = True`, followed by the benchmark above.

---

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

**Measured** (`benchmark_risk_scores.py`, synthetic data, this laptop): 20k events and 500 drivers take about 0.4 to 0.55 s. At the target size (100k events, 5,000 drivers) the original takes **about 20 to 24 s**, which is over the 10 s budget. Going from the small case to the target multiplies D x N by 50, and the time rose by about the same factor, which is the signature of the quadratic term.

### 3b. Rewrite

Code: `risk_scores.py`. The function keeps its **original signature** (`calculate_rolling_risk_scores(events_file, window_days=30)`) and output format, so it is a drop-in replacement. The only addition is an optional `now` argument, because the original called `datetime.now()` internally, which made it impossible to test or reproduce. It defaults to `datetime.now()`, so existing callers are unaffected. The module docstring and the comments next to each optimisation explain the changes.

**The optimisations, and what each is actually worth** (measured in `benchmark_risk_scores.py`, 100,000 events / 5,000 drivers):

| # | Change | Effect |
|---|---|---|
| 1 | **One pass over the events, accumulating into per-driver dictionaries** (`totals`, `counts`, `daily`). A driver's numbers are updated as its events go by, so we never search for them. | **This is the whole win.** It removes the D x N term: about 20 to 24 s becomes about 0.09 to 0.12 s (roughly 200 times faster). I timed a version with only this change (`grouped_only`) and it already accounts for essentially all of the improvement. |
| 2 | Look up `RISK_WEIGHTS.get` and `datetime.fromisoformat` once, outside the loop. | Micro-optimisation. Measured together with change 3 (see the note under the table). |
| 3 | Compute each event's weight and duration score once and use it for both the total and the daily breakdown (the original recomputed them in two loops). | Small. The two additions to the total stay separate and in the original order, so the result is identical. Changes 2 and 3 were timed together: across three runs of the benchmark (two of mine, one of yours) the full rewrite's scoring took 0.060 to 0.117 s against 0.088 to 0.122 s with change 1 alone, a saving of roughly 4% to 30% of what remained, and never more than about 0.03 s. That is small in absolute terms but not zero, and it varies from run to run. |

I am reporting 2 and 3 as minor on purpose. The first draft of this answer listed "parse each timestamp once" as an optimisation, but the original already parsed each event once, so that was not a real change and I removed it.

**Behaviour deliberately preserved**, so the output is identical and not just close: every driver in the file appears in the output even with no events in the window; an event name with no weight (for example `Tailgating`) adds weight 0 but still adds its duration term; events are added in file order with the same arithmetic, so the floating-point totals are bit-identical; and on a tie for `highest_risk_day` the day seen first wins.

**Evidence of correctness:**
- `test_risk_scores.py` (8 tests) compares the rewrite with the original using `==`, not a tolerance, on random data with three seeds, and on targeted cases: a driver with no events in the window, an unweighted event name, a tie for highest day, the inclusive window boundary, and the pure `score_events` function.
- Identical results on the real `events.json` (with `now` fixed at 2022-01-06, since the file is old) and on both synthetic sizes.

**Results:**

| Size | Original | Rewrite (scoring only) | Rewrite (file read + scoring) |
|---|---|---|---|
| 20k events, 500 drivers | 0.4 to 0.55 s | about 0.01 s | about 0.03 to 0.04 s |
| **100k events, 5,000 drivers** | **about 20 to 24 s** | **about 0.06 to 0.12 s** | **about 0.2 to 0.5 s** |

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
