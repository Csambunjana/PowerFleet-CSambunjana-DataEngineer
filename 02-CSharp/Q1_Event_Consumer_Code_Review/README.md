# Part 2, Question 1 — Event Consumer Code Review

**Files in this folder**

| File | What it is |
|---|---|
| `EventConsumerService.cs` | 1b: the corrected consumer. The three fixes are marked `FIX 1`, `FIX 2`, `FIX 3`. |
| `EventConsumer.csproj` | Project file (.NET 8, Confluent.Kafka, Npgsql). |

**How to run** (repository root; setup is in the [root README](../../README.md#how-to-run-the-checks)). .NET 8 needs the two `export` lines from Setup.

```bash
(cd 02-CSharp/Q1_Event_Consumer_Code_Review && dotnet build)
```

Expected: `Build succeeded.` with `0 Warning(s)` and `0 Error(s)`. The first build downloads the Confluent.Kafka and Npgsql packages, so it needs internet.

This project is **build-only**: there are no automated tests for the consumer, because testing it properly needs a live Kafka broker and Postgres. The three test scenarios in 1c describe how that would be done.

---

> **Verified:** compiles with 0 errors and 0 warnings. **Not verified:** it has never run, because that needs a live Kafka broker and Postgres. The test scenarios in 1c are described, not executed.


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
