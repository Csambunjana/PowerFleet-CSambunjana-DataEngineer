"""Static checks on docker-compose.prod.yml (Docker is not installed, so `docker compose config` cannot be used).
Run: .venv/bin/python 03-Infrastructure/Q2_Docker_For_Production/check_compose.py [path-to-compose-file]
These checks prove the file parses and that it no longer contains the dev-file problems. They do NOT prove the
containers start."""
import sys
from pathlib import Path

import yaml

path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).with_name("docker-compose.prod.yml")
doc = yaml.safe_load(path.read_text())
services = doc["services"]
problems = []

for name, svc in services.items():
    if "ports" in svc:
        problems.append(f"{name}: publishes host ports")
    if svc.get("restart") not in ("unless-stopped", "always", "on-failure"):
        problems.append(f"{name}: no restart policy")
    if "healthcheck" not in svc:
        problems.append(f"{name}: no healthcheck")
    if "logging" not in svc:
        problems.append(f"{name}: no log rotation")
    if "limits" not in svc.get("deploy", {}).get("resources", {}):
        problems.append(f"{name}: no resource limits")
    if "networks" not in svc:
        problems.append(f"{name}: not on a named network")
    deps = svc.get("depends_on", {})
    if isinstance(deps, list):
        problems.append(f"{name}: depends_on is a list (no readiness condition)")
    for dep, cfg in (deps.items() if isinstance(deps, dict) else []):
        if dep not in services:
            problems.append(f"{name}: depends_on unknown service {dep}")
        if cfg.get("condition") != "service_healthy":
            problems.append(f"{name}: depends_on {dep} without service_healthy")
    for v in svc.get("volumes", []):
        if isinstance(v, str) and v.startswith(("./processor", "/var/log")):
            problems.append(f"{name}: dev bind mount {v}")
    for k, v in (svc.get("environment") or {}).items():
        if any(s in k.upper() for s in ("PASSWORD", "SECRET", "TOKEN")) and not k.upper().endswith("_FILE"):
            problems.append(f"{name}: secret in environment: {k}")
    image = svc.get("image")
    if image is None:
        problems.append(f"{name}: built on the host (`build:`), no versioned image from a registry")
    elif image.endswith(":latest") or ":" not in image:
        problems.append(f"{name}: unpinned image {image}")

if "version" in doc:
    problems.append("obsolete top-level `version` key")
for vol in ("kafka-data", "zk-data", "pgdata"):
    if vol not in doc.get("volumes", {}):
        problems.append(f"missing named volume {vol}")
used_secrets = {s for svc in services.values() for s in svc.get("secrets", [])}
if not used_secrets <= set(doc.get("secrets", {})):
    problems.append("service uses an undefined secret")

if problems:
    print("PROBLEMS:\n  " + "\n  ".join(problems))
    sys.exit(1)
print(f"OK: {len(services)} services passed {path.name} static checks")
