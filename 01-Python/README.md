# Part 1: Python

One folder per question. Open a folder to see its answer (`README.md`) and its code.

| Question | Folder | Sub-questions answered |
|---|---|---|
| Q1: Incident Debugging | [`Q1_Incident_Debugging/`](Q1_Incident_Debugging/README.md) | 1a debugging process, 1b all bugs with fixes, 1c three unit tests |
| Q2: Data Validation | [`Q2_Data_Validation/`](Q2_Data_Validation/README.md) | 2a data-quality issues, 2b validation framework, 2c rules not implemented |
| Q3: Performance Optimisation | [`Q3_Performance_Opt/`](Q3_Performance_Opt/README.md) | 3a profile, 3b rewrite, 3c AWS Lambda constraints |

Run all Part 1 tests from the repository root (setup is in the [root README](../README.md#how-to-run-the-checks)): `pytest 01-Python -q`, which should report `37 passed`.

---

## Decision Log

**Assumptions**
- The supplied `event_processor.py` is the authority on bugs; the logs describe symptoms. They do not match exactly (the code crashes with `KeyError` and has no logging), which I flag in 1a instead of papering over it.
- Reports are by **UTC date** because events have no timezone. If the business wants local-day reports, events need a device or driver timezone (trips have one, events do not). I did not invent a mapping.
- `event_duration` is in seconds. **The brief does not say, so this is an open question for the data owner.** The sample looks synthetic: all four event types share the same 1 to 240 spread (medians 112 to 129), and a 4-minute "harsh" event would be odd in real data. The validator's 3,600-second plausibility limit depends on this unit.
- **Which day each log covers.** The four logs are Friday 2026-04-10 to Monday 2026-04-13, all at 02:00. The brief says "Thursday through Sunday". I read that as the four days of data, with each nightly run reporting the previous day, so the Friday run is Thursday's report and no log is missing. This is an inference: nothing in the code confirms that the job processes the previous day. The real gap is that no run from before the failure is included, so there is no good run to compare against.
- **Python version.** The brief lists Python 3.9+. I ran everything on Python 3.14 with pandas 3.1. For older Pythons I checked what I could without installing them: a static scan for 3.9-incompatible type hints (one file needed `from __future__ import annotations`, now added), `pip` resolution of the dependencies for 3.9 to 3.14, and the Part 1 tests on the oldest pandas and pytest the requirements allow (pandas 2.3.3, pytest 8.4.2), which pass. The Spark tests need Python 3.11+ because pyspark 4 does; on older Python they are skipped.

**Alternatives considered**
- Q1: fixing only the string comparison. Rejected, since the script still crashes on the groupby index.
- Q1: raising an exception on empty per-org results. I chose WARNING plus an empty file, because "no overspeeding for this org today" is legitimate, and I want downstream readers to always find a file.
- Q2: using pydantic / pandera / Great Expectations. They are good, but a small dependency-free framework is easier to review in an assessment and makes the severity model explicit. In production I would likely adopt pandera or GX for the schema part.
- Q2: rejecting stale and unknown-event records. Chose FLAG to avoid losing safety data.
- Q3: pandas groupby or Polars. A pure-Python single pass already runs in about 0.06 to 0.12 s at the target size and has no dependencies.
- Q3: changing the function signature to take a list of events. Rejected because the brief says to rewrite the function and keep the output; I kept the original signature and added only an optional `now`.

**AI tools used**
- **Tool:** Kiro (AI coding assistant). **Editor:** Visual Studio Code. See the README for how I worked.
- **What I used it for:** debugging the event processor and writing the fixed script and its three tests (Q1); designing the validation framework and tests, and profiling `events.json` (Q2); rewriting the risk-score function and benchmarking it against the original (Q3).
- **How I directed it:** I guided Kiro with prompts, one task at a time, so that it did exactly what each question asks. When its output did not match what I wanted I corrected it with further prompts (for example: go task by task and explain each action; use only the number of tests the question allows; make the code readable for other engineers).
- **My own work:** I read the requirements for this part myself and decided which assumptions to keep (they are listed above). I asked for the code comments, for clarity and readability, and Kiro wrote them. At my request Kiro also installed the tools needed to run and check the work (pytest, in a local virtual environment).
- **How it was checked:** the fixed script and tests were run against the real `events.json` (240 overspeeding events); the same tests fail on the original script; the validator was run on the real file and on a deliberately broken one; the rewrite gives results identical to the original, about 0.06 to 0.12 s against about 20 to 24 s at 100,000 events and 5,000 drivers. 37 tests pass.
- **Not verified:** the code on a real Python 3.9 or 3.10 interpreter (only the checks listed in the assumptions above), and the explanation that organisation ids of different types caused the zero-row logs, which I could only label as a hypothesis.
