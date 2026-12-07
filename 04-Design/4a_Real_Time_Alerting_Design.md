# Part 4, Task a — Real-Time Alerting Design

## Facts that shape the design

| Fact | Consequence |
|---|---|
| 50,000 events/hour at peak is **about 14 events per second** (50,000 / 3,600) and about 100 events per customer per hour on average. | This is small. It needs no big-data streaming cluster. The difficulty is **correctness, reliability and residency**, not throughput. Any design that adds a heavy distributed engine is solving a problem we do not have. |
| Availability of 99.5% per month is about **3.6 hours of allowed downtime** (0.5% of 720 hours). | One bad deploy or one long outage of a third-party service can use the whole month. We need redundancy, a way to *measure* availability, and a rule for what happens to alerts during an outage. |
| Team is 2 Python, 1 C#/.NET, 1 DevOps. No hires. | Build with the languages we have (Python for the evaluator, .NET for notifications, where FCM and SendGrid already exist). Do not choose a JVM stream processor nobody here knows. |
| `events.json` has an event timestamp but **no ingestion timestamp**. | I cannot measure how late events reach us. If devices batch or buffer over cellular networks, a significant part of the 30 seconds could be spent before our system sees the event. This is the biggest unknown and is risk 1 in 4d. |
| Part 1 found that `driver_id` appears under **two organisations** in the sample. | State must be keyed by `(organisation_id, driver_id)`, not driver alone, or one driver's events could trigger alerts for another customer. |

**Requirement ambiguities I would settle with product and the insurer in week 1.** The design makes a default choice for each, shown in brackets, so work can start:
1. Where does the 30 seconds start: at the event on the device, or when it reaches our Kafka? [from arrival at Kafka]
2. Do all four event types count equally? [yes, any of the four]
3. Is the window sliding or fixed? [sliding: evaluated on each event]
4. After an alert, how long before the same driver can alert again? [15-minute cooldown]
5. What if the event arrives very late (device was offline)? [count it, but only notify if the triggering event is less than 5 minutes old]
6. "Notified" means what: provider accepted the message, or delivered to the device/inbox? [provider accepted; delivery is outside our control]

On alert volume: in the sample file the 3-events-in-15-minutes rule would fire 49 times for 6 drivers over 5 days (about 1.6 per driver per day). That sample is synthetic and uniform, so it may not reflect real fleets, but if real data looks similar, managers will get **alert fatigue**. This is worth asking the insurer: the rule is theirs, but the cost of too many alerts falls on us.

---

## 4a. The real-time alerting design

### Architecture

```mermaid
flowchart LR
  subgraph CELL["One alerting cell (global, EU and BR run the same stack)"]
    DEV["IoT devices"] --> KE[("Kafka: driver-events")]

    KE -->|"existing consumer groups, unchanged"| BATCH["Hourly batch: Airflow + PySpark"]
    BATCH --> PG[("PostgreSQL: risk scores")]
    PG --> WEB[".NET dashboard backend"]

    KE -->|"NEW consumer group: alert-evaluator"| EVAL["Alert evaluator x2 (Python)"]
    EVAL <-->|"atomic Lua script: window, dedup, cooldown"| REDIS[("Redis: primary + replica")]
    EVAL --> KA[("Kafka: driver-alerts")]

    KA --> NOTIF["Notification service x2 (.NET)"]
    NOTIF --> LOG[("alert_log: Postgres, separate schema")]
    NOTIF -.->|"look up manager + device tokens"| PG
    NOTIF --> FCM["Firebase Cloud Messaging"]
    NOTIF --> SG["SendGrid"]
  end

  CANARY["Synthetic canary: 1 test alert per minute"] --> KE
  NOTIF -.->|"measured end to end"| CANARY
```

**Flow, in order.**
1. Devices publish to the existing `driver-events` topic. Nothing changes upstream.
2. A **new consumer group**, `alert-evaluator`, reads the same topic. Kafka lets many groups read one topic independently, so the batch pipeline's consumers see no difference except a tiny extra read load (about 14 events per second).
3. For each event, the evaluator runs **one atomic Redis Lua script**: add the event to that driver's window, drop entries older than 15 minutes, count what remains, and if the count is 3 or more and no cooldown key exists, set the cooldown and return "fire".
4. A "fire" result publishes an alert message to a new `driver-alerts` topic. The evaluator commits its Kafka offset only after the alert is published (the same at-least-once-plus-idempotency approach as Part 2).
5. The **.NET notification service** consumes `driver-alerts`, looks up the fleet manager and device tokens using the data the backend already has, calls the existing FCM and SendGrid integrations, and records the result in `alert_log`.
6. A **canary** publishes a synthetic test event for a test driver every minute, so each cell continuously measures its own end-to-end latency and availability. We cannot claim 99.5% without measuring it.

### Technology choices and why

| Component | Choice | Why it fits **this** team and load | Rejected alternatives |
|---|---|---|---|
| Event source | Existing Kafka topic, new consumer group | No new ingestion path, no change to producers or to the batch pipeline. | A second copy of the stream: needless duplication and cost. |
| Window logic | **Python service** (`confluent-kafka`) with state in **Redis sorted sets** | 14 events/second is trivial for one process. Python is what 2 of 4 engineers know, and the batch pipeline is already Python. A sorted set per driver (score = event time, member = event id) gives sliding window, count and expiry in a few commands. Using the event id as the member makes duplicate deliveries harmless. | **Flink / Kafka Streams:** correct tools for large streams, but JVM, cluster operations and state-store tuning for 14 events/s, with nobody on the team who runs them. **Spark Structured Streaming:** micro-batch latency plus an always-on cluster, expensive for this volume, though we know Spark. **Polling PostgreSQL:** adds query load to the database the dashboard and batch job use, which is exactly the disruption we must avoid, and polling adds its own lag. **Lambda + DynamoDB with TTL:** workable and serverless, but a new stack for everyone and harder to run identically in three regions. |
| State store | **Managed Redis, primary + replica** | The window is only 15 minutes of data, so state is tiny: assuming 50,000 active drivers at under 1 KB each, about 50 MB at most (assumption, not measured). Survives evaluator restarts. Does not depend on how the topic is keyed. | **In-memory state with Kafka partitioning by driver**, rebuilt after restart by rewinding 15 minutes: removes a component, and is my plan B. I rejected it as the default because I do not know how the topic is keyed (events for one driver could be spread over partitions), and a restart or rebalance would silently lose the cooldown state. |
| Hand-off between steps | Kafka topic `driver-alerts` | Alerts are **durable**: if the notifier is down, alerts wait in Kafka rather than being lost. It gives replay, and decouples the two services so they deploy and fail independently. | Direct HTTP call from evaluator to notifier: simpler, but any notifier outage drops alerts or forces the evaluator to build its own queue. |
| Notification | **Existing .NET backend code** for FCM and SendGrid, wrapped in a small consumer service | The integrations already exist and are tested in production. The C# engineer owns them. Reusing avoids rewriting and re-testing provider code in 8 weeks. | New Python integration: duplicate work and a second place to maintain provider keys and templates. |
| Idempotency | `alert_id = hash(org, driver, triggering event id)` with a unique constraint in `alert_log` | Kafka redelivers messages. Without this a restart sends the manager the same alert twice. | None considered seriously; this is the standard answer. |
| Infrastructure | Terraform for one **parameterised cell**; managed containers with rolling deploys; managed Redis | One definition deployed three times (global, EU, BR) is the only way a team of one DevOps can run three regions. Rolling deploys keep alerts flowing during releases. | Hand-built per-region setups: they drift and cannot be audited. |
| Monitoring | Metrics from each hop, consumer lag, alerts per minute, provider error rates, canary result; paging alerts on canary failure or lag | The SLO is measured, not assumed. | Logs only: you learn about an outage from the insurer. |

### Latency budget (30 seconds, starting at arrival in Kafka)

| Hop | Budget | Note |
|---|---|---|
| Kafka consume (evaluator) | 1 s | Tight poll, no batching delay. |
| Redis Lua evaluation | under 0.1 s | One round trip. |
| Publish to `driver-alerts` and consume | 1 s | |
| Look up recipients, build message | 1 s | Cache device tokens. |
| FCM and SendGrid API calls | 5 s | Called **in parallel**, with a 5 s timeout and one retry; push is the fast channel. |
| **Total expected** | about 8-10 s | Leaves about 20 s for variance and retries. |

These are targets I would verify with a load test in week 3, not measurements. The device-to-Kafka part is outside this budget and unknown (see risk 1).

### Integration with the existing batch pipeline, without disrupting it

- **Read-only on the shared pieces.** The new service only *reads* the events topic through its own consumer group, so it cannot change anything the batch consumers see. It has its own Kafka ACLs and client quotas, so a bug in it cannot starve the others.
- **No writes to the tables the dashboard and batch job use.** Alert data goes in a **separate schema** (or database) with its own credentials. The only access to existing data is a read-only lookup of managers and device tokens, through a read replica if one exists.
- **Separate compute.** Own containers and own Redis, so a memory leak in a new service cannot take memory from Postgres (the lesson from Part 3 Q2).
- **Independent release and rollback.** A feature flag per organisation, so the alerting can be switched off for one customer, or entirely, without touching the batch pipeline.
- **A safety net for correctness:** a nightly job compares the alerts fired with what the existing batch aggregates show for the same period, to detect missed or spurious alerts. It also lets us run **shadow mode** (evaluate and log, but do not notify) before turning notifications on.
