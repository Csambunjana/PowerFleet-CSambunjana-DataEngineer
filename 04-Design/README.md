# Part 4: Design Scenario

Real-time driver safety alerts: 3 or more safety events by one driver within 15 minutes, with a push notification and an email to the fleet manager within 30 seconds.

One file per task of the brief:

| Task | File |
|---|---|
| **a)** Real-time alerting design: architecture diagram, technology choices, integration with the batch pipeline | [`4a_Real_Time_Alerting_Design.md`](4a_Real_Time_Alerting_Design.md) |
| **b)** Data residency (EU and Brazil) | [`4b_Data_Residency.md`](4b_Data_Residency.md) |
| **c)** Phased rollout plan, with who does what | [`4c_Phased_Rollout_Plan.md`](4c_Phased_Rollout_Plan.md) |
| **d)** Top 3 risks and mitigations | [`4d_Top_3_Risks.md`](4d_Top_3_Risks.md) |
| **e)** Reply to the CEO about predictive alerts (3–4 sentences) | [`4e_Reply_To_CEO_Predictive_Alerts.md`](4e_Reply_To_CEO_Predictive_Alerts.md) |

> **What this is.** A design, so nothing here was run. The only checks I could make are arithmetic and a small analysis of `data/events.json`, quoted where used. The cost figures in 4a are my own rough estimates and must be checked with the cloud provider's calculator in week 1. The Mermaid diagram was not rendered by a tool; preview it in VS Code (Markdown Preview Mermaid extension) or on GitHub before submitting.

---

## Decision Log

**Assumptions I made**
- The existing platform runs in one cloud region with Kafka, Postgres, and a .NET backend that already holds fleet managers, device tokens and FCM/SendGrid integrations. The cloud provider is not stated; I use AWS-style terms as examples.
- Whether the existing pipeline already respects EU/Brazil residency is unknown. I design the new system to be compliant independently and flag the question.
- The Kafka topic's partition key is unknown, which is why I did not rely on partition-local state.
- 50,000 events per hour is the peak across all customers; about 50,000 active drivers (a guess) for the Redis size. I do not know the real driver count. Cross-check: the sample file has about 1.4 events per driver per hour, which puts 50,000 events per hour at about 36,000 active drivers, the same order of magnitude. The sample looks synthetic, so this supports the guess only loosely. At that rate a driver has about 0.35 events inside a 15-minute window, so the real state is far smaller than the 1 KB per driver bound (about 50 MB).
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
