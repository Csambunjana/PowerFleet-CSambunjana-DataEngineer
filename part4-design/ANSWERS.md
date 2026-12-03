# Part 4: Design scenario

Real-time driver safety alerts: 3 or more safety events by one driver within 15 minutes, with a push and an email to the fleet manager within 30 seconds.

> **What this is.** A design, so nothing here was run. The only checks I could make are arithmetic and a small analysis of `data/events.json`, quoted where used. The cost figures in 4a are my own rough estimates and must be checked with the cloud provider's calculator in week 1. The Mermaid diagram was not rendered by a tool; preview it in VS Code (Markdown Preview Mermaid extension) or on GitHub before submitting.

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
| State store | **Managed Redis, primary + replica** | The window is only 15 minutes of data, so state is tiny: assuming 50,000 active drivers at under 1 KB each, well under 100 MB (assumption, not measured). Survives evaluator restarts. Does not depend on how the topic is keyed. | **In-memory state with Kafka partitioning by driver**, rebuilt after restart by rewinding 15 minutes: removes a component, and is my plan B. I rejected it as the default because I do not know how the topic is keyed (events for one driver could be spread over partitions), and a restart or rebalance would silently lose the cooldown state. |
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

---

## 4b. Data residency (EU: GDPR, Brazil: LGPD)

**First, a question I cannot answer from the brief:** do the EU and Brazil customers' raw events *already* leave their regions today, for example into a central Kafka cluster or the batch pipeline? If they do, the alerting system is not the main compliance problem, and the existing platform needs the same fix. I assume the existing platform is either compliant or being fixed, and design the new system to be compliant on its own. Legal and compliance should confirm; this is not a decision engineers can make alone.

**Where personal data can leak.** Driver identity and behaviour are personal data. In this system data can leave a region through: the event stream itself, the Redis state, the alert messages, the alert log, **and the notification providers**. FCM (Google) and SendGrid (Twilio) are global services, so the push or email body itself can carry personal data out of the region. This is the part that is easy to miss.

### Options

| Option | How it works | Trade-offs |
|---|---|---|
| **A. Regional cells** (recommended) | Deploy the same stack (evaluator, Redis, notifier, alert log, and a regional Kafka topic) **inside** each region. EU and Brazil events are processed entirely there. Only code, configuration and metrics without personal data are shared. | **For:** residency is true by construction and easy to explain to an auditor. Same Terraform with a region parameter, so the extra work is mostly configuration. **Against:** cost and operations are multiplied (3 cells), and 5 of 500 customers (about 1%) need two extra cells. Needs the events to be ingested into regional Kafka (see the opening question). |
| **B. One global system with tenant filtering** | Everything centralised, with logical separation per customer. | Cheapest and simplest, but personal data **does** leave the region. Fails the requirement. Rejected. |
| **C. Central processing on pseudonymised data** | Hash driver IDs before they leave the region and process centrally. | Under GDPR, pseudonymised data is still personal data, and LGPD is similar, so this only reduces risk. It needs legal sign-off and still moves data. Rejected as the default; a possible later option if legal agrees. |
| **D. Defer EU and Brazil** | Launch the feature for the global customers first; add the regions later. | Delivers on time with the least risk, but breaks the promise to any pilot customers who are in those regions. A commercial decision. |

**Recommendation: A, with D as the fallback.** Build the cell as a parameterised module from the start, deploy the global cell first, then EU and Brazil in weeks 5-6, and put those customers in the last ramp group (4c). If the regional cells slip, EU and Brazil customers wait (option D), and sales must be told early, not in week 8.

**Handling the notification providers.** Send **minimal payloads**: an opaque alert id and generic text ("Safety alert for your fleet: open the dashboard"), with no driver name or event detail. The app or dashboard then fetches the details from the **regional** backend over an authenticated call. This keeps personal data in-region while still using FCM and SendGrid. The cost is a less informative notification and one more tap for the manager. I would also check, in week 1, which regional options SendGrid and FCM offer, and what the contracts and DPAs say. I have not verified those and will not assume.

**Other residency details:** regional Redis, Kafka and `alert_log` live only in their region; backups and logs stay in-region (a common slip); metrics sent to a central monitoring system must not contain driver ids or names; access from engineers outside the region to regional data is itself a transfer, so use audited just-in-time access.

---

## 4c. Phased rollout (8 weeks, 4 engineers)

Roles: **P1** and **P2** are the two Python engineers, **C#** is the .NET engineer, **DevOps** is the DevOps engineer. I assume about 25% of the team's time still goes to running the existing batch pipeline and dashboard (support, on-call, bug fixes). That leaves roughly 24 of the 32 engineer-weeks (4 people x 8 weeks) for this work, which is why the plan keeps 1 week of slack at the end and has a deferred list.

| Week | Goal | P1 (Python) | P2 (Python) | C# | DevOps |
|---|---|---|---|---|---|
| **0-1** | Decisions and facts | Spike: Redis Lua sliding window and cooldown, and a unit-test suite for it | **Measure device-to-Kafka lag from existing data** and the real per-driver event rate (this settles risk 1 and the alert-volume question) | Confirm FCM/SendGrid code is reusable, and recipient lookup (who is "the fleet manager", device tokens) | Terraform skeleton for one cell; environments; ACLs and quotas; ask legal and compliance the residency questions |
| **1-4** | **MVP, global cell only**, internal test fleet | Evaluator service: consumer, window, dedup by event id, cooldown, publishes `driver-alerts`; metrics | Event simulator and replay tool (replay `events.json` at speed), end-to-end test, latency measurement by hop, load test at 10x peak | Notification service: consume alerts, resolve recipients, call FCM and SendGrid, `alert_log` with unique `alert_id`, retries with backoff, dead-letter, email if push fails | Deploy the cell, CI/CD with rolling deploys, dashboards, runbook draft, canary |
| **4** | *Checkpoint:* alerts work end to end in staging; p95 latency measured | | | | |
| **5-6** | **Reliability and pilot readiness** | Idempotency and late-event rules, failure handling for Redis down (stop committing offsets, catch up), per-org feature flag | **Shadow mode in production** for pilot customers (evaluate, log, do not notify), nightly reconciliation against batch results | Delivery-failure handling, rate limits, delayed-alert policy | Redis failover test and chaos tests (kill evaluator, notifier, Redis primary, simulate FCM outage), **deploy EU and Brazil cells**, on-call rota, paging on canary and lag |
| **7** | **Pilot wave 1**: about 10 of the 50 customers, notifications on | Fix issues from shadow mode (false positives, missed alerts) | Monitor latency and volumes; tune cooldown with product | On-call for notifier; fix delivery issues | On-call for platform; verify the SLO measurement is accurate |
| **8** | **Waves 2 and 3**: remaining global customers, then EU and Brazil if their cells passed the checks | Bug fixes only | Report: measured availability and latency for the insurer | Bug fixes only | Go/no-go review; handover |

**Explicitly deferred, and why:**
- **Predictive alerts** (see 4e): needs data and a model we do not have.
- **Per-customer configurable thresholds and windows.** Hard-code 3 events in 15 minutes, but read it from a config object keyed by organisation so the change later is small.
- **Notification preferences, quiet hours, escalation chains, SMS, acknowledgement and snooze in the UI.** Nice for managers, not in the insurer's requirement.
- **Alert history and analytics in the dashboard, and feeding alerts into the batch risk score.** The `alert_log` already holds the data to do it later.
- **Active-active across regions, and a move to a stream-processing engine (Flink).** The load does not justify them yet; revisit if volume grows 10x or the rules become complex.
- **Exactly-once end to end.** At-least-once with idempotent consumers gives the same result for this problem.

**Why this order:** the riskiest unknown (latency from the device) is measured in week 1, before any build decision depends on it. Reliability work (weeks 5-6) comes before customers, not after. Shadow mode is a cheap way to find false positives and missed alerts using real traffic before a manager gets a notification. The regions come after the global cell works because they reuse it.

---

## 4d. Top 3 risks and mitigations

**Risk 1: The 30-second promise depends on things we do not control or have not measured.**
- *Why it is the top risk:* the budget in 4a covers only our part. If devices batch events or cellular uplinks are slow, the time before an event reaches Kafka could use much of the 30 seconds. Also, "notified" is not defined, and FCM and SendGrid delivery times are outside our control (email in particular is slower and less predictable than push).
- *Mitigation:* In week 1, measure the delay between the event timestamp and its Kafka ingestion time, using existing data (the sample file lacks this field, so it needs the real topic's timestamps). Agree in writing with the insurer where the clock starts and what "notified" means. Make **push the primary channel**, email secondary. Time-stamp every hop so we can see where time goes. Escalate by week 2 if the measured device lag already consumes most of the budget. Better to renegotiate in week 2 than to miss in week 8.

**Risk 2: Reliability (99.5% monthly) and team capacity.**
- *Why:* 3.6 hours a month is small. New stateful parts (Redis, two services, three regions) are run by a 4-person team that still supports the existing system. One long incident or one bad deploy could consume the entire budget. The insurer's measurement of "uptime" is also undefined (does a Google or SendGrid outage count?).
- *Mitigation:* Two instances of every service and a Redis replica with automatic failover, tested in week 6. Kafka keeps alerts during an outage, so downtime delays alerts instead of losing them, and a clear rule says what to do with late alerts (send if under 15 minutes old, otherwise log only). A **canary** every minute measures availability the same way the insurer will. Rolling deploys, feature flags and a rule of no releases at peak hours. A written runbook and an on-call rota with two people per week. Agree the SLA definition (provider outages excluded or covered by the email fallback). Protect the plan by keeping 1 week of slack and cutting scope (4c deferred list) before cutting reliability work.

**Risk 3: Data residency and compliance blow up scope, cost or timing.**
- *Why:* two extra regional cells for about 1% of customers is real work for one DevOps engineer. Legal questions are open (does the existing platform already move data? do FCM and SendGrid count as transfers?), and an answer in week 6 could change the design.
- *Mitigation:* Ask legal and compliance in week 0, not later. Build the cell as a single parameterised module from the start so EU and Brazil are a configuration change, not new work. Use minimal notification payloads. Place EU and Brazil customers in the last rollout wave, with option D (defer) as the agreed fallback, and tell sales now which customers it affects. Keep a cost check: my rough estimate is about $1,700-2,500 per month for all three cells including Redis and a small regional Kafka, plus about $300 for monitoring, leaving headroom under the $5,000 limit. That estimate is unverified and must be checked in week 1, because Kafka in a region is the largest and least certain item.

*Other risks I considered and ranked lower:* alert fatigue from too many alerts (mitigated by cooldown, shadow mode, and asking the insurer about the rule), and stale or missing device tokens making pushes fail (mitigated by the email fallback and token clean-up).

---

## 4e. Reply to the CEO: "Can we also do predictive alerts?"

Possibly, but not as part of this launch, and I would not promise it yet. Predicting a dangerous event needs history that links earlier driving behaviour to later incidents, a trained model whose false-alarm rate we can measure (a manager who gets wrong warnings stops trusting all of them), and probably richer signals than the four event types we have today. Doing it well is a research-and-data project of months, not something that fits in the 8 weeks while we also deliver the alerts the insurer is paying for. A sensible next step is to start collecting alert outcomes now, then test cheaply whether a simple early warning (for example, two events in 10 minutes) really does precede the third event, because that uses the system we are already building and shows if a model is worth the investment.

---

## Decision Log (Part 4)

**Assumptions I made**
- The existing platform runs in one cloud region with Kafka, Postgres, and a .NET backend that already holds fleet managers, device tokens and FCM/SendGrid integrations. The cloud provider is not stated; I use AWS-style terms as examples.
- Whether the existing pipeline already respects EU/Brazil residency is unknown. I design the new system to be compliant independently and flag the question.
- The Kafka topic's partition key is unknown, which is why I did not rely on partition-local state.
- 50,000 events per hour is the peak across all customers; about 50,000 active drivers (a guess) for the Redis size. I do not know the real driver count.
- "Within 30 seconds" starts at arrival in Kafka (see the ambiguities list); "notified" means accepted by FCM/SendGrid.
- About 25% of team time goes to existing systems; the regional cell cost figures are my estimates, not quotes.

**Alternatives I considered**
- **Architecture:** Flink, Kafka Streams, Spark Structured Streaming, Lambda + DynamoDB, PostgreSQL polling, and in-memory state with replay. Chose Python + Redis because the load is about 14 events per second, the team knows Python, and it adds no JVM or cluster. The in-memory option is my plan B if Redis is rejected.
- **Hand-off:** direct HTTP between evaluator and notifier versus a Kafka topic. Chose Kafka for durability and independent failure.
- **Residency:** regional cells, one global system, pseudonymised central processing, deferring the regions. Chose regional cells with deferral as the fallback.
- **Phasing:** building the regions first (rejected: the cell has to work before it is copied), and launching to all 50 pilots at once (rejected: no way to find false positives safely, so I added shadow mode and waves).
- **Notification content:** rich notifications with driver and event detail (better for managers) versus minimal, in-region payloads. Chose minimal for residency; this is a product trade-off worth confirming.

**AI tools used**
- **Tool:** Kiro (AI coding assistant). **Editor:** Visual Studio Code. See the README for how I worked.
- **What I used it for:** drafting the architecture, the options analysis, the rollout plan and the risks, and running two small calculations on `events.json` (the load arithmetic and how often the alert rule fires).
- **How I directed it:** I guided Kiro with prompts, one task at a time, so that it did exactly what each question asks. When its output did not match what I wanted I corrected it with further prompts (for example: go task by task and explain each action; use only the number of tests the question allows; make the code readable for other engineers).
- **My own work:** I read the requirements for this part myself and decided which assumptions to keep (they are listed above). I asked for the code comments, for clarity and readability, and Kiro wrote them. At my request Kiro also installed the tools needed to run and check the work.
- **How it was checked:** the arithmetic and the two calculations on the sample data were run, and the quoted figures match their output.
- **Not verified:** this is a design, so nothing was built or run. The cost figures, the latency budget and the number of active drivers are my estimates, not measurements. The Mermaid diagram was not rendered by a tool.
