# Part 4, Task c — Phased Rollout Plan (8 weeks, 4 engineers)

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
