# Part 2: C#

Files: `EventConsumerService.cs` (Q1b), `EventDeduplicator.cs` (Q2a), `EventDeduplicatorTests.cs`.

> **What was and was not verified.** I installed .NET 8 (`dotnet@8` via Homebrew) and built both projects: `FleetTelematics.csproj` compiles with 0 errors and 0 warnings against Confluent.Kafka 2.x and Npgsql 8. The 12 xUnit cases for the de-duplicator pass, and stayed green over 20 repeated runs (the two tests that race 64 threads are the ones most likely to be flaky). **Not verified:** `EventConsumerService` has never been run. It needs a live Kafka broker and Postgres, and the integration tests in 1c (crash between write and commit, DB outage, hostile payload) are described, not executed. Treat its behaviour as reviewed and compiled, not proven.
>
> Run it yourself: `cd part2-csharp && dotnet build` and `cd part2-csharp/tests && dotnet test`.

---

## Question 1: Event consumer code review

### 1a. Issues

Line numbers refer to `resources/event_consumer.cs`.

| # | Sev. | Lines | Problem | Consequence | Reported issue |
|---|---|---|---|---|---|
| 1 | 🔴 | 33-34, 54-58 | `EnableAutoCommit = true` (every 5 s) **and** a manual `Commit()` after flush. Auto-commit acknowledges messages as they are *consumed*, not as they are *written*. | A crash or restart loses everything that was in `_buffer` (up to 499 events) but whose offset was already committed. | 3 (missing events) |
| 2 | 🔴 | 32 | `AutoOffsetReset.Latest`. For a new consumer group, or when committed offsets have expired, the consumer starts at the end of the topic. | Every event produced while the service was down or being redeployed is skipped forever. | 3 |
| 3 | 🔴 | 68-82 | `FlushBuffer` inserts row by row with no transaction. If row 300 of 500 throws, rows 1-299 are committed, the exception escapes, and **`_buffer.Clear()` never runs**. | The next message re-triggers the flush (`Count >= 500`) and rows 1-299 are inserted again. | 1 (duplicates) |
| 4 | 🔴 | 54-65, 68-82 | Same path: after a failed flush the buffer is never cleared and keeps growing by one event per message, and each message re-attempts the failing flush of the entire ever-larger buffer. The `catch` only logs and continues. | Unbounded memory growth until OOM (the ~6 h crash). While the DB is unavailable the service is both leaking memory and hammering the DB. | 2 (memory) |
| 5 | 🔴 | 72-74 | SQL built by string interpolation from Kafka message content. | SQL injection: anyone who can publish to the topic (a compromised device, a bug) can run arbitrary SQL with `app_user` rights. Also breaks on any value with a quote (`O'Brien`), so legitimate data fails and trips issue 3's path. | security |
| 6 | 🔴 | 82 | No idempotency: plain `INSERT`, no unique key on `event_id`, no `ON CONFLICT`. Kafka is at-least-once, so redelivery after rebalance/crash is normal. | Every redelivery creates a duplicate row. Even with fix 1 duplicates would still occur after a crash between write and commit. | 1 |
| 7 | 🔴 | 51, 60-64 | Deserialisation errors (poison message) are caught, logged to the console, and then the offset moves on. | The message is permanently lost with no record of it. A schema change at the producer would silently drop **all** events. | 3 |
| 8 | 🟡 | 106-111 | `DriverEvent` uses PascalCase properties and `string Id`; `data/events.json` has `event_name`, `driver_id`, numeric `id`. `JsonSerializer.Deserialize` with default options is case-sensitive and does not map snake_case; a numeric `id` into `string` throws. Also `Deserialize` can return `null` and `_buffer.Add(null)` would then NRE inside the flush. | If the topic matches the sample file, every message fails or deserialises as empty objects. I could not verify the topic schema, so verify it. | 3 |
| 9 | 🟡 | 17 | Production DB password in source (and now in git history). | Credential leak; rotation requires redeploy. Fix: env var / secret manager and **rotate this password**. | security |
| 10 | 🟡 | 25-26 | A single long-lived `NpgsqlConnection`, opened once, never reopened. | After a DB failover or idle-timeout the service is permanently broken (all flushes fail) until restart, and issue 4 turns that into a memory leak. Use a pooled `NpgsqlDataSource`. | 2 |
| 11 | 🟡 | 54, 92 | Flush only when `Count >= 500`. With low traffic, events sit in memory for an arbitrary time. | Higher latency to the database and a bigger loss window on crash. Add a time-based flush. | 3 |
| 12 | 🟡 | 42-65 | `while (true)` with no cancellation, and the consumer is never closed or disposed. No hot-loop protection after errors (`catch` then immediately `Consume` again). | No graceful shutdown: on SIGTERM the group waits for the session timeout before rebalancing, buffered events are lost. Error storms spin the CPU and the log. | 3 |
| 13 | 🟡 | 37-38 | No rebalance handling. The buffer may hold events of partitions that have been reassigned. | The new owner re-reads them, so more duplicates (made harmless by fix 6) and possible loss with auto-commit. | 1, 3 |
| 14 | 🟡 | 70-78 | One command and one round trip per event. | 500 round trips per batch limits throughput; during backlog catch-up the consumer can exceed `max.poll.interval.ms` and get kicked from the group (more rebalances). | 2 (indirect) |
| 15 | 🟢 | 81 | `Console.WriteLine($"Flushed {_buffer.Count} ...")` runs after `Clear()`, so always prints 0. | Misleading logs during an incident. | n/a |
| 16 | 🟢 | 84-101 | `ProcessHistoricalEvents` reads the whole file in memory, flushes without a transaction, and shares `_buffer`/`_dbConnection` with the consumer loop (not thread-safe if called while `Start()` runs; `_dbConnection` is null before `Start()`). | Crash on large files; surprising state sharing. | n/a |
| 17 | 🟢 | 14-21 | Hard-coded broker, topic, group; `Timestamp` and ids passed as strings; `double` duration; no logging framework. | Maintainability. | n/a |

Priority: 1, 2, 3, 4, 6 explain the three symptoms; 5 is the most serious *security* issue.

### 1b. The top three fixes

Full code in `EventConsumerService.cs`. Each change is marked `FIX n`.

**Fix 1: offset management** (issues 1, 2, 13; reported issue 3)
- `EnableAutoCommit = false`, `EnableAutoOffsetStore = false`.
- Track `last offset + 1` per partition and `Commit(...)` those offsets **only after** the DB write succeeded.
- `AutoOffsetReset = Earliest`.
- Revoked handler flushes and commits the buffer; lost handler drops it.
- Graceful shutdown (`CancellationToken`, final flush, `consumer.Close()`).
- Result: at-least-once delivery, no committed-but-unwritten events.

**Fix 2: write path** (issues 3, 5, 6, 14; reported issue 1)
- One parameterised statement per batch: `INSERT ... SELECT * FROM unnest(@ids, @drivers, ...) ON CONFLICT (event_id) DO NOTHING`.
- A single statement is atomic: all rows or none, so there is no partial-batch duplicate.
- Values are bound parameters: no injection.
- Requires `UNIQUE (event_id)` on the table (migration noted at the top of the file). With at-least-once delivery plus an idempotent sink the duplicate problem is closed at the database, which is the only place that can truly guarantee it.

**Fix 3: failure handling** (issues 4, 7, 10; reported issue 2)
- The batch is bounded by `BatchSize` and time, and is cleared **only** after a successful write and commit.
- Transient DB errors retry with exponential backoff (1, 2, 4, 8 s) **without calling `Consume`**, so memory stays flat (backpressure). After the attempts are exhausted the exception propagates, the process exits without committing, and the orchestrator restarts it. It resumes from the last committed offset, and the idempotent insert absorbs the replay.
- Malformed messages go to a dead-letter topic (synchronous, acknowledged produce) instead of being silently dropped.
- Pooled `NpgsqlDataSource` instead of one long-lived connection; credentials from environment variables.
- Deserialisation uses `[JsonPropertyName]` mapping to the snake_case sample data and a null/validity check.

Known limitations I chose not to hide: a *non-transient* DB error (for example one bad row violating a column constraint) fails the whole batch and crash-loops. The next step would be to retry that batch row by row and dead-letter the offending row. I did not implement it. Column types (`bigint`, `timestamptz`) are assumed from the sample data.

### 1c. Tests

Three scenarios. Each says what is set up, what is done, and what is asserted. Scenarios 1 and 2 need a real Kafka and Postgres (for example Testcontainers); scenario 3 can be partly unit-tested with fakes. None of the three has been run.

1. **Crash between write and commit does not duplicate (integration).**
   Setup: Testcontainers Kafka and Postgres with the unique constraint; publish 1,000 events with ids 1..1000. Run the service with a hook that throws after `WriteBatch` of the first batch but before `Commit`. Restart the service with the same group id.
   Assert: `SELECT count(*), count(DISTINCT event_id) FROM driver_events` returns 1000 and 1000, and the committed offset equals the end offset.

2. **Failing database does not grow memory or lose data (integration/fault injection).**
   Setup: same containers; publish 10,000 events; pause the Postgres container (Toxiproxy `timeout` toxic also works) so every write fails.
   Assert: the service stops consuming (consumer lag stays high and committed offsets do not move), the process exits after retries rather than growing, and `GC.GetTotalMemory` / working set stays within a fixed bound while it retries. Unpause the DB and restart: the table ends with exactly 10,000 distinct rows.

3. **Malformed and hostile messages (unit with fakes, plus one integration).**
   Setup: publish `{"id":1,"driver_id":1,"organisation_id":1,"event_name":"x'); DROP TABLE driver_events;--","event_duration":5,"timestamp":"2022-01-01T00:00:00Z"}`, a message of `not json`, and a valid message.
   Assert: the table still exists and contains the injection string stored as a literal value; the `not json` payload is on the DLQ with its source offset in a header; the valid event is stored; all three offsets are committed.


---

## Question 2: Event de-duplication

### 2a. C# implementation

`EventDeduplicator.cs`, tests in `EventDeduplicatorTests.cs` (8 test methods: window boundary, sweep, 64-thread race on a new id, 64-thread race on an expired id, invalid input, number/string id equality, cap behaviour).

How the requirements are met:
- **Detect and discard duplicates in a configurable window (default 1 h):** `TryAccept(id)` returns `Accepted`, `Duplicate` or `Invalid`. The window is a constructor argument.
- **Thread safety:** a `ConcurrentDictionary<string,long>` of id to expiry ticks. First sighting is `TryAdd`, which is atomic, so exactly one of N racing threads wins. An *expired but unswept* entry is refreshed with `TryUpdate(id, new, old)`, a compare-and-swap, so exactly one racing thread wins that case as well. There are no locks, so a slow caller cannot block others.
- **Expiry and bounded memory:** lazy (expired entries are treated as absent) plus a periodic `Sweep()` on a timer (default every window/10, min 1 s). The sweep uses `ICollection<KeyValuePair>.Remove`, which removes only if the value still matches, so it can never delete an entry that was just refreshed. A hard `maxEntries` cap (default 5 million) bounds worst-case memory; at the cap it fails *open* (accepts without tracking) because dropping real events is worse than occasionally passing a duplicate.
- The window is measured on arrival time using an injectable clock (`Func<DateTimeOffset>`), which makes the time-dependent tests deterministic.

### 2b. Same service in Python

The core data structure would be a dict of `event_id -> expiry` (a monotonic timestamp), guarded by a `threading.Lock`, plus a way to expire. The main difference is what thread safety means. In CPython the GIL makes single dict operations atomic, but check-then-set (`if id not in d: d[id] = ...`) is not atomic across threads, so I would still hold a lock around the whole "check, compare expiry, set" sequence. A lock is simple, and for I/O-bound use it is fine. There is no lock-free compare-and-swap dictionary in the standard library, so the C# design (`TryAdd`/`TryUpdate`) does not translate directly. If the service is async (`asyncio`), no lock is needed because the check-and-set between two `await` points cannot be interleaved, but it would break if someone later runs it from threads.

For expiry I would avoid scanning a big dict. Keep a second structure ordered by expiry, a `collections.deque` of `(expiry, id)` (arrival times are monotonic, so the deque is already sorted) or a heap, and pop from the left on each call (amortised O(1)) until the head is not expired. That removes the need for a background timer thread. If the dict value is the latest expiry, a stale deque entry is detected by comparing it to the dict before deleting. `cachetools.TTLCache(maxsize, ttl)` does this out of the box, with a size cap and a TTL, and is what I would reach for first (it is not thread-safe by itself, so it still needs a lock). `time.monotonic()` is better than wall-clock time for expiry because it is not affected by clock adjustments.

The important operational difference is that Python scales out by **processes**, not threads (GIL). Multiple worker processes each have their own dict, so duplicates that reach different workers are not detected. In practice I would partition by `event_id` hash so duplicates always land on the same worker (as Kafka does with a key), or move the state to Redis with `SET key value NX EX 3600`, which is an atomic "set if not exists with expiry" and gives the same semantics across processes and restarts. The in-process C# version loses its state on restart; the Redis version does not, and in a multi-instance deployment I would use that or the database's unique constraint as the source of truth.

### 2c. C# vs Python for data engineering services

**Example 1: a long-running Kafka consumer that writes to Postgres with strict latency (choose C#).** This is the service in Q1. It is a CPU-and-I/O-concurrent daemon that must hold state (offsets, batches, de-dup windows) for months. .NET gives real multi-threading without a GIL, low steady-state memory with predictable GC, and strong typing that catches the `DriverEvent` schema-drift class of bug at compile time. Confluent.Kafka (librdkafka) and Npgsql are first-class and mature. The deciding factor in this company is also team composition: the dashboard backend is already C#/.NET, so the same engineer can own the consumer and the API that reads its table, share the DTO library, and the existing FCM/SendGrid code (Part 4) can be reused directly.

**Example 2: a nightly transformation/aggregation or ad-hoc analysis job (choose Python).** The Q1 and Q3 jobs are columnar transformations over a file. pandas/Polars/PySpark do this in a few lines, the data team already works in them, and a notebook or `pytest` loop makes iteration fast. Running it in C# would mean hand-writing joins and group-bys, or pulling in Spark.NET (poorly maintained). Start-up time and memory barely matter for a job that runs once a night, and the ecosystem (Spark, Airflow, Great Expectations, ML libraries) is Python-only in practice. The trade-off is that Python's weaker typing needs compensating with validation (Part 1) and tests.

A rule of thumb: services (always on, concurrent, stateful, latency-bound, integrated with the .NET backend) in C#; batch/analytics/ML-adjacent work (data-shaped, short-lived, library-rich) in Python. Hiring is the tie-breaker: with 2 Python engineers and 1 C# engineer, anything that only the C# engineer can maintain is a bus-factor risk, so I would keep the C# surface area small and well-tested.

---

## Decision Log (Part 2)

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
