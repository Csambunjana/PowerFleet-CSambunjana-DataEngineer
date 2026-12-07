# Part 3, Question 2 — Docker for Production

**Files in this folder**

| File | What it is |
|---|---|
| `docker-compose.prod.yml` | 2b: the corrected compose file. |
| `check_compose.py` | Static checks on a compose file (Docker is not needed). |

**How to run** (repository root; setup is in the [root README](../../README.md#how-to-run-the-checks)). Docker is **not** needed: the checker only reads the YAML.

1. Check the corrected file:

```bash
python 03-Infrastructure/Q2_Docker_For_Production/check_compose.py
```

   Expected: `OK: 4 services passed docker-compose.prod.yml static checks`

2. Check the **original** development file, to see what was wrong with it:

```bash
python 03-Infrastructure/Q2_Docker_For_Production/check_compose.py ~/Downloads/data-engineer-assessment/assessment/resources/docker-compose.yml
echo "exit code: $?"
```

   Expected: a `PROBLEMS:` list of **32** findings (no restart policy, published ports, passwords in the environment, no volumes for Kafka, and so on) and `exit code: 1`.

This proves the file is well-formed and no longer has those problems. It does **not** prove the containers start; `docker compose -f 03-Infrastructure/Q2_Docker_For_Production/docker-compose.prod.yml config` and then `up` in a test environment would.

---

> **What was and was not run.** Docker is not installed, so no container was started. `check_compose.py` parses `docker-compose.prod.yml` and checks for the problems below (published ports, no restart policy, no healthchecks, secrets in environment, dev bind mounts, missing volumes, and so on). It passes the corrected file and reports 32 problems in the original, so the checker does tell them apart. That proves the file is well-formed YAML with the right structure. It does **not** prove that Kafka, Zookeeper and Postgres start, or that the healthcheck commands exist in those images. Run `docker compose -f docker-compose.prod.yml config` and then `up` in a test environment first.

### 2a. What is wrong, and what actually goes wrong

Ordered by how much damage each one does. "Original line" refers to `resources/docker-compose.yml`.

#### Data loss

| # | Problem (original lines) | What goes wrong in production |
|---|---|---|
| 1 | **Kafka and Zookeeper have no volumes** (9-19, 4-7). Postgres has one. | Their data lives in the container's writable layer. `docker compose up` after an image bump, `down`, or a host reboot that recreates the container **deletes every message not yet consumed and all topic and offset metadata**. Consumers then restart with no committed offsets, and with `AutoOffsetReset=Latest` (Part 2) skip the backlog. Postgres survives, Kafka does not, so the two silently disagree. |
| 2 | **Postgres runs on one host with only a Docker volume** (45-47). No backup, no replica. | A dead disk or an accidental `docker volume rm` / `compose down -v` is permanent data loss. A named volume is not a backup. Needs scheduled dumps or WAL archiving, with a tested restore. |
| 3 | **Replication factor 1 on a single broker** (19). | Any broker restart is an outage; losing the disk loses the topic. Fine for a laptop, not for the system of record for safety events. |
| 4 | **Topics auto-create** (default `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`). | A typo in a topic name creates a new empty topic with default partitions and replication. The producer "succeeds" and the consumer waits forever on the real topic. Events go to the wrong place with no error. |

#### Security

| # | Problem | What goes wrong |
|---|---|---|
| 5 | **Credentials in the compose file** (30-31, 43-44): `admin` / `admin123`. | The file is in git, so anyone with repo access, now and in the history, has the DB password. Environment variables are also readable with `docker inspect` and in `/proc`. Rotating requires editing and committing. |
| 6 | **Postgres publishes 5432** (39-40) with that password. | Port 5432 is bound on all host interfaces. Anyone on the network (or the internet if the host has a public IP) can try `admin/admin123`. Docker also edits iptables itself, so a host firewall like `ufw` often does **not** protect published container ports. |
| 7 | **Kafka publishes 9092 with `PLAINTEXT` and no auth** (13-14, 18). | Anyone who can reach the port can read or write every topic. And `ADVERTISED_LISTENERS` says `kafka:9092`, a name that only resolves inside the Docker network, so outside clients connect, get redirected to an unresolvable hostname, and fail. Looks open, but does not work. |
| 8 | **The app connects as `admin`**, the Postgres superuser (30, 43). `POSTGRES_USER` in the official image is always a superuser. | A bug or SQL injection in the processor (compare Part 2) can drop tables, read every database, or run OS commands via `COPY ... PROGRAM`. The app needs INSERT on one or two tables. |
| 9 | **Container runs as root with a writable filesystem and all capabilities** (no `user`, `read_only`, `cap_drop`). | A compromise of the processor becomes root inside the container, with a much easier path to escape. |
| 10 | **Source code is bind-mounted** (`./processor:/app`, 34) and **`build:` happens on the host** (22). | Whatever is on the host's disk at that moment is what runs, so two hosts can run different code. Someone editing a file on the server changes production with no review or git history. You cannot roll back to "the version from Tuesday". |

#### Availability and operations

| # | Problem | What goes wrong |
|---|---|---|
| 11 | **`depends_on` with no `condition`** (11-12, 23-25). It only controls start *order*. | The processor starts the moment Kafka's and Postgres's containers *exist*, not when they accept connections. Postgres takes seconds to initialise (much longer on first start with `init.sql`), Kafka waits for Zookeeper. The processor crashes on startup, and with no restart policy it **stays down**. |
| 12 | **No `restart` policy on any service.** | The default is `no`. A crash, an OOM kill, or a host reboot leaves the pipeline off until someone notices. Nightly jobs miss their window silently. |
| 13 | **No healthchecks.** | Docker cannot tell "running" from "working". A hung processor looks healthy. Nothing can restart it, and `depends_on` cannot wait for real readiness. |
| 14 | **No memory or CPU limits.** | One leaking service (Part 2's consumer leaked until OOM) takes all host memory. Linux's OOM killer then picks a victim, and it is often Postgres, the biggest process. A leak in the processor corrupts or stops the database. |
| 15 | **No log rotation, and a host bind mount over `/var/log`** (35). The default `json-file` driver never rotates. | Logs fill the disk, which then stops Postgres and Kafka too (disk full is a common cause of a Postgres crash). Mounting a host directory at `/var/log` also hides whatever the image keeps there, and the host directory needs matching ownership, so it fails with permission errors when the UID differs. Logs should go to stdout. |
| 16 | **No graceful shutdown time** (default stop timeout 10 s). | `docker stop` sends SIGTERM, waits 10 s, then SIGKILL. A consumer flushing a batch and committing offsets (Part 2) can be killed mid-write. This is a source of duplicates and lost batches at every deploy. |
| 17 | **A single `event-processor` instance, started with `up -d`.** | Recreating the container stops the old one before the new one is ready, so every deploy is downtime, and any crash is an outage. |
| 18 | **Floating image tag** `postgres:15` (38) and no versioned application image. | `docker compose pull` can move you to a newer minor version without anyone deciding to. The app image is built locally and has no tag to roll back to. |
| 19 | **No explicit network** (everything on the default network). | Fine for three containers, but there is no boundary between services, and nothing marks which ones may be reached from outside. |
| 20 | `version: '3.8'` (1). | Obsolete in Compose v2, which prints a warning and ignores it. Harmless but confusing. |
| 21 | Zookeeper-based Kafka. | Confluent has moved to KRaft (no Zookeeper); it is an extra component to run and patch. Not urgent, but plan it. |

### 2b. Corrected file, and what I would actually use

**The file: `docker-compose.prod.yml`** for a **single host**. How each item is handled:

| Issues | Change |
|---|---|
| 1 | Named volumes `zk-data`, `zk-log`, `kafka-data` (and the existing `pgdata`). |
| 3, 4 | Auto topic creation off. Replication stays 1 because there is one broker; the file says so. |
| 5 | Docker `secrets:` with `POSTGRES_PASSWORD_FILE` and `DB_PASSWORD_FILE`; the password file is git-ignored and generated with `openssl`. The app has to read `DB_PASSWORD_FILE` (small code change). |
| 6, 7, 19 | No `ports:` anywhere. Services share an `internal: true` network named `backend`. Admin access uses `docker compose exec`, or an SSH tunnel. |
| 8 | Not fully fixed in the file: the image makes `POSTGRES_USER` a superuser. Fix in `init.sql` (below), then change `DB_USER`. |
| 9 | `user: 10001:10001`, `read_only: true` with a `tmpfs` for `/tmp`, `cap_drop: [ALL]`, `no-new-privileges`. |
| 10, 18 | An image from a registry with a required, immutable `PROCESSOR_TAG` (the compose file refuses to start without it). No source mount. Postgres pinned to `15.8`. |
| 11, 13 | `healthcheck` on every service and `depends_on: condition: service_healthy`. |
| 12 | `restart: unless-stopped`. |
| 14 | `deploy.resources.limits` on every service, and a JVM heap cap on Kafka that fits inside its limit. |
| 15 | Rotation on all services (10 MB x 5 files) and no `/var/log` mount. |
| 16 | `stop_grace_period: 60s` and `init: true` so SIGTERM reaches the app. |
| 17 | `replicas: 2` for the processor. During a deploy, restart the replicas one at a time (`docker compose up -d --no-deps --scale ...` or a short script). Kafka consumers share a group, so one running consumer keeps processing while the other restarts. This only helps if the topic has at least 2 partitions. |
| 20 | `version:` removed; `name:` added. |

**Least-privilege role** (issue 8). Add to `init.sql`, then set `DB_USER` to `fleet_app`:

```sql
CREATE ROLE fleet_app LOGIN PASSWORD :'app_password';   -- supply via psql variable or a one-off secret
GRANT CONNECT ON DATABASE fleet_db TO fleet_app;
GRANT USAGE ON SCHEMA public TO fleet_app;
GRANT INSERT, SELECT ON driver_events TO fleet_app;
```

**What I could not verify, and you should check before relying on it:**
- **The Kafka topic is not created by this file.** Automatic creation is off, so the topic `driver-events` has to be created once by hand; the exact command is in the compose file's header. Without it, the processor has nothing to read. I did not add a creation service because it would need its own healthcheck and restart rules, and I cannot test it without Docker.
- Healthcheck commands (`nc` in the Zookeeper image, `kafka-broker-api-versions` in the Kafka image) are what I believe those images contain. They have not been run.
- The processor healthcheck assumes the app touches `/tmp/healthy`. That app code was not in the assessment, so it is an assumption.
- `deploy.replicas` and `deploy.resources.limits` are honoured by Docker Compose v2 outside Swarm. Older v1 ignores them.

**What I would use instead, if I were free to choose.** For the data stores, **managed services** (Amazon RDS for PostgreSQL or Aurora, and Amazon MSK or Confluent Cloud for Kafka), with the container platform running only the stateless processor. Reasoning: the two things this compose file cannot give you are what managed services sell, namely replication across availability zones and backups with point-in-time restore. Both are expensive to build and easy to get wrong with a team of 5. The cost is money, and the budget is unknown. A reasonable compromise is managed Postgres (the system of record, and cheap) with self-hosted Kafka, since Kafka can be rebuilt from its producers, but only if device data can be replayed, which I do not know. The compose file above is the fallback when budget rules that out, and it is explicitly single-host.

### 2c. "Compose in production, or Kubernetes?"

**My answer: not Kubernetes now. Stay on Compose short term, but put the stateful parts on managed services, and look at a managed container service (such as AWS ECS on Fargate) before Kubernetes if zero-downtime deploys become a hard requirement.** The reasoning, against each factor you listed:

| Factor | Assessment |
|---|---|
| **Team: 4 engineers, 1 DevOps** | Kubernetes adds a platform to operate: cluster upgrades every few months, networking and ingress, RBAC, storage classes, certificate and secret management, and debugging a new class of failures. With one DevOps person, that person becomes the on-call platform team and a single point of failure. The managed control plane does not remove most of this; it removes the control plane only. |
| **Services: 3 today, 6-8 in a year** | Compose handles 6-8 services on one or two hosts without trouble. Kubernetes starts paying for itself later, roughly past 10-15 services, multiple teams, or many environments. I would not choose it for 8. |
| **Zero-downtime deployments** | This is the real weakness of plain Compose: `up -d` recreates a service, so there is a gap, and there is no built-in rolling update or automatic rollback. For the **Kafka consumer** this is manageable (two replicas, restart one at a time, as in the file). For anything behind HTTP, such as the .NET dashboard API, you would need a reverse proxy with health checks (Traefik or nginx) in front. If that becomes something to maintain, this is the point to move, to a managed service with rolling deploys, health-based replacement and rollback built in, rather than to Kubernetes. |
| **Budget** | Kubernetes' costs are mostly the engineer-time above plus the node overhead. As far as I know, EKS charges about $73 per month per cluster for the control plane alone (please verify current pricing), before nodes, load balancers and monitoring. ECS on Fargate has no control-plane fee. Compose on one or two small instances is the cheapest, which matters when the budget is tight. |

**Triggers that would change my answer**, so the decision is not permanent: more than about 10 services; a need for autoscaling or scheduling across several hosts; a second environment per team; a hire with real Kubernetes experience; or an SLA that a single host cannot meet (one host is one failure domain, whichever tool you use). Until one of those happens, the time is better spent on backups, monitoring, alerting and deploy automation, which Kubernetes would also need.

One thing to say clearly to the team: **the biggest risk in this file is not Compose, it is running Kafka and Postgres on the same single host as the application.** Moving that is worth more than choosing an orchestrator.
