# Part 4, Task b — Data Residency (EU: GDPR, Brazil: LGPD)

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
