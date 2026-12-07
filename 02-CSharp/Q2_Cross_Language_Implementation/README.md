# Part 2, Question 2 — Cross-Language Implementation

**Files in this folder**

| File | What it is |
|---|---|
| `EventDeduplicator.cs` | 2a: the thread-safe de-duplication service. |
| `EventDeduplicatorTests.cs` | 2a: its xUnit tests. |
| `EventDeduplicator.csproj` | Project file for the service (no packages). |
| `tests/EventDeduplicator.Tests.csproj` | Project file for the tests. |

**How to run** (repository root; setup is in the [root README](../../README.md#how-to-run-the-checks)). .NET 8 needs the two `export` lines from Setup.

```bash
(cd 02-CSharp/Q2_Cross_Language_Implementation && dotnet build)
```

Expected: `Build succeeded.` with 0 warnings and 0 errors.

```bash
(cd 02-CSharp/Q2_Cross_Language_Implementation/tests && dotnet test)
```

Expected: `Passed!  - Failed: 0, Passed: 12, Skipped: 0, Total: 12`. (8 test methods, shown as 12 cases because the invalid-input test runs with 5 different inputs.)

To check the two concurrency tests are not flaky, repeat the run 20 times:

```bash
(cd 02-CSharp/Q2_Cross_Language_Implementation/tests && for i in $(seq 1 20); do dotnet test --no-build 2>&1 | grep -E "Passed!|Failed!"; done)
```

Every line should say `Passed!`.

---

> **Verified:** compiles; 12 xUnit test cases pass, and stayed green over 20 repeated runs of the two tests that race 64 threads.


### 2a. C# implementation

`EventDeduplicator.cs`, tests in `EventDeduplicatorTests.cs` (8 test methods: window boundary, sweep, 64-thread race on a new id, 64-thread race on an expired id, invalid input, number/string id equality, cap behaviour).

How the requirements are met:
- **Detect and discard duplicates in a configurable window (default 1 h):** `TryAccept(id)` returns `Accepted`, `Duplicate` or `Invalid`. The window is a constructor argument.
- **Thread safety:** a `ConcurrentDictionary<string,long>` of id to expiry ticks. First sighting is `TryAdd`, which is atomic, so exactly one of N racing threads wins. An *expired but unswept* entry is refreshed with `TryUpdate(id, new, old)`, a compare-and-swap, so exactly one racing thread wins that case as well. There are no locks, so a slow caller cannot block others.
- **Expiry and bounded memory:** lazy (expired entries are treated as absent) plus a periodic `Sweep()` on a timer (default every window/10, min 1 s). The sweep uses `ICollection<KeyValuePair>.Remove`, which removes only if the value still matches, so it can never delete an entry that was just refreshed. A hard `maxEntries` cap (default 5 million; measured at about 0.9 GB, so lower it for a small container, see the Decision Log) bounds worst-case memory; at the cap it fails *open* (accepts without tracking) because dropping real events is worse than occasionally passing a duplicate.
- The window is measured on arrival time using an injectable clock (`Func<DateTimeOffset>`), which makes the time-dependent tests deterministic.

### 2b. Same service in Python

The core data structure would be a dict of `event_id -> expiry` (a monotonic timestamp), guarded by a `threading.Lock`, plus a way to expire. The main difference is what thread safety means. In CPython the GIL makes single dict operations atomic, but check-then-set (`if id not in d: d[id] = ...`) is not atomic across threads, so I would still hold a lock around the whole "check, compare expiry, set" sequence. A lock is simple, and for I/O-bound use it is fine. There is no lock-free compare-and-swap dictionary in the standard library, so the C# design (`TryAdd`/`TryUpdate`) does not translate directly. If the service is async (`asyncio`), no lock is needed because the check-and-set between two `await` points cannot be interleaved, but it would break if someone later runs it from threads.

For expiry I would avoid scanning a big dict. Keep a second structure ordered by expiry, a `collections.deque` of `(expiry, id)` (arrival times are monotonic, so the deque is already sorted) or a heap, and pop from the left on each call (amortised O(1)) until the head is not expired. That removes the need for a background timer thread. If the dict value is the latest expiry, a stale deque entry is detected by comparing it to the dict before deleting. `cachetools.TTLCache(maxsize, ttl)` does this out of the box, with a size cap and a TTL, and is what I would reach for first (it is not thread-safe by itself, so it still needs a lock). `time.monotonic()` is better than wall-clock time for expiry because it is not affected by clock adjustments.

The important operational difference is that Python scales out by **processes**, not threads (GIL). Multiple worker processes each have their own dict, so duplicates that reach different workers are not detected. In practice I would partition by `event_id` hash so duplicates always land on the same worker (as Kafka does with a key), or move the state to Redis with `SET key value NX EX 3600`, which is an atomic "set if not exists with expiry" and gives the same semantics across processes and restarts. The in-process C# version loses its state on restart; the Redis version does not, and in a multi-instance deployment I would use that or the database's unique constraint as the source of truth.

### 2c. C# vs Python for data engineering services

**Example 1: a long-running Kafka consumer that writes to Postgres with strict latency (choose C#).** This is the service in Q1. It is a CPU-and-I/O-concurrent daemon that must hold state (offsets, batches, de-dup windows) for months. .NET gives real multi-threading without a GIL, low steady-state memory with predictable GC, and strong typing that catches the `DriverEvent` schema-drift class of bug at compile time. Confluent.Kafka (librdkafka) and Npgsql are first-class and mature. The deciding factor in this company is also team composition: the dashboard backend is already C#/.NET, so the same engineer can own the consumer and the API that reads its table, share the DTO library, and the existing FCM/SendGrid code (Part 4) can be reused directly.

**Example 2: a nightly transformation/aggregation or ad-hoc analysis job (choose Python).** The Q1 and Q3 jobs are columnar transformations over a file. pandas/Polars/PySpark do this in a few lines, the data team already works in them, and a notebook or `pytest` loop makes iteration fast. Running it in C# would mean hand-writing joins and group-bys, or pulling in Spark.NET (poorly maintained). Start-up time and memory barely matter for a job that runs once a night, and the ecosystem (Spark, Airflow, Great Expectations, ML libraries) is Python-only in practice. The trade-off is that Python's weaker typing needs compensating with validation (Part 1) and tests.

A rule of thumb: services (always on, concurrent, stateful, latency-bound, integrated with the .NET backend) in C#; batch/analytics/ML-adjacent work (data-shaped, short-lived, library-rich) in Python. Hiring is the tie-breaker: with 2 Python engineers and 1 C# engineer, anything that only the C# engineer can maintain is a bus-factor risk, so I would keep the C# surface area small and well-tested.
