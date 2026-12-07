# Part 2: C#

One folder per question. Open a folder to see its answer (`README.md`) and its code.

| Question | Folder | Sub-questions answered |
|---|---|---|
| Q1: Event Consumer Code Review | [`Q1_Event_Consumer_Code_Review/`](Q1_Event_Consumer_Code_Review/README.md) | 1a issues with severity, 1b fix of the top three, 1c test scenarios |
| Q2: Cross-Language Implementation | [`Q2_Cross_Language_Implementation/`](Q2_Cross_Language_Implementation/README.md) | 2a C# de-duplicator, 2b how it would look in Python, 2c C# vs Python trade-offs |

> **What was and was not verified.** .NET 8 (`dotnet@8`, through Homebrew) was installed and both projects were built: the consumer compiles with 0 errors and 0 warnings against Confluent.Kafka 2.x and Npgsql 8, and the de-duplicator's 12 xUnit cases pass. **Not verified:** the consumer has never been run (it needs a live Kafka and Postgres), so its behaviour is reviewed and compiled, not proven.

**To run:** each question's README has a *How to run* section. In short, from the repository root with .NET 8 set up as in the root README: `(cd 02-CSharp/Q2_Cross_Language_Implementation/tests && dotnet test)` should report 12 passed.

---

## Decision Log

**Assumptions**
- .NET 6+ (C# 10), Confluent.Kafka 2.x, Npgsql 7+ (for `NpgsqlDataSource`). `driver_events.event_id` is `bigint` and can take a unique constraint. The Kafka payload matches `data/events.json` (snake_case, numeric ids). The original class contradicts that, so this needs checking against the real topic.
- At-least-once delivery with an idempotent sink is acceptable. Exactly-once with Kafka transactions would not help because the sink is Postgres, not Kafka.
- Processing order across partitions does not matter.
- For the de-duplicator, the window is on arrival time (see the file header); each service instance has its own state.

**Alternatives considered**
- Q1: storing offsets in the DB in the same transaction as the data (true exactly-once). Rejected as more code and operational surface, and `ON CONFLICT` gives the same result here.
- Q1: `COPY ... FROM STDIN (BINARY)` into a staging table. Faster for very large batches, but `unnest` is simpler and fast enough at 500-row batches.
- Q1: pausing partitions (`consumer.Pause`) during DB outages instead of exiting. It avoids restarts but hides a long outage from the orchestrator and complicates rebalancing. Fail-fast plus restart was simpler and safer.
- Q2: `MemoryCache` with sliding expiration. It does not give an atomic "add if absent" without extra locking, and its eviction is not deterministic (size-based compaction can drop entries inside the window).
- Q2: `lock` with a plain `Dictionary` + `Queue`. Correct and simpler, but serialises all producers. The lock-free version is not much longer.
- Q2: event-timestamp-based windows. Rejected because of clock skew and unbounded retention.

**AI tools used**
- **Tool:** Kiro (AI coding assistant). **Editor:** Visual Studio Code. See the README for how I worked.
- **What I used it for:** reviewing the Kafka consumer and writing the corrected version (Q1), and writing the thread-safe de-duplicator, its tests and the Python and trade-off discussion (Q2).
- **How I directed it:** I guided Kiro with prompts, one task at a time, so that it did exactly what each question asks. When its output did not match what I wanted I corrected it with further prompts (for example: go task by task and explain each action; use only the number of tests the question allows; make the code readable for other engineers).
- **My own work:** I read the requirements for this part myself and decided which assumptions to keep (they are listed above). I asked for the code comments, for clarity and readability, and Kiro wrote them. At my request Kiro also installed the tools needed to run and check the work (.NET 8 SDK, through Homebrew).
- **How it was checked:** both C# projects compile with no warnings; the de-duplicator's 12 test cases pass, including repeated runs of the two concurrency tests.
- **Not verified:** the consumer has never been run against a real Kafka broker and Postgres, so the offset-commit and database behaviour is reviewed, not proven; the three test scenarios in Q1c are described, not run. The two examples in Q2c are realistic scenarios, not taken from my own experience.
