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
- `event_duration` is in seconds (not stated).
- "Thursday" in the incident text vs Friday in the first log entry: treated as missing logs rather than an error.
- The code is written for Python 3.9+ and pandas, but I only ran it on Python 3.14 with pandas 3.x, so 3.9 compatibility is untested.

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
- **Not verified:** Python 3.9 compatibility (only Python 3.14 was run), and the explanation that organisation ids of different types caused the zero-row logs, which I could only label as a hypothesis.
