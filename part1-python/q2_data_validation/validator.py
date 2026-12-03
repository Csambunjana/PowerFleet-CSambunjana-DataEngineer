"""
validator.py - rule-based validation for hourly events.json files.

Severity model
  REJECT   record is unusable; excluded from clean output.
  FLAG     record is kept but listed for human review.
  AUTOFIX  record is repaired deterministically; original value is logged in the report.

Usage:  python validator.py events.json [--out report.json] [--clean clean.json]
Exit codes: 0 ok, 1 file-level failure (missing/empty/invalid JSON/wrong shape), 2 records were rejected.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

REJECT, FLAG, AUTOFIX = "REJECT", "FLAG", "AUTOFIX"

KNOWN_EVENTS = {"Harsh Braking", "Harsh Acceleration", "Harsh Cornering", "Overspeeding"}
REQUIRED_FIELDS = ("id", "timestamp", "organisation_id", "driver_id", "event_name", "event_duration")
MAX_DURATION_S = 3600           # >1h for a single harsh event is almost certainly a device fault
FUTURE_TOLERANCE = timedelta(minutes=5)   # device clock skew
MAX_AGE = timedelta(days=30)    # late-arriving data beyond this is flagged, not rejected


class FileLevelError(Exception):
    """Input cannot be validated at all."""


@dataclass
class Issue:
    rule: str
    severity: str
    message: str


@dataclass
class Report:
    total: int = 0
    clean: list = field(default_factory=list)
    rejected: list = field(default_factory=list)       # (record_index, record, [Issue])
    flagged: list = field(default_factory=list)        # (record_index, [Issue])
    autofixed: list = field(default_factory=list)      # (record_index, [Issue])
    dataset_issues: list = field(default_factory=list)

    def summary(self) -> dict:
        by_rule: dict[str, Counter] = defaultdict(Counter)
        for _, _, issues in self.rejected:
            for i in issues:
                by_rule[i.severity][i.rule] += 1
        for bucket in (self.flagged, self.autofixed):
            for _, issues in bucket:
                for i in issues:
                    by_rule[i.severity][i.rule] += 1
        return {
            "total_records": self.total,
            "passed_clean": self.total - len(self.rejected) - len(self.flagged) - len(self.autofixed),
            "passed_with_autofix": len(self.autofixed),
            "passed_with_flags": len(self.flagged),
            "rejected": len(self.rejected),
            "issues_by_severity_and_rule": {k: dict(v) for k, v in by_rule.items()},
            "dataset_level_issues": self.dataset_issues,
            "sample_rejections": [
                {"index": i, "record": r, "issues": [x.__dict__ for x in iss]} for i, r, iss in self.rejected[:10]
            ],
        }

    def render_text(self) -> str:
        s = self.summary()
        lines = [
            "VALIDATION REPORT",
            f"  total records        : {s['total_records']}",
            f"  passed clean         : {s['passed_clean']}",
            f"  passed w/ auto-fix   : {s['passed_with_autofix']}",
            f"  passed w/ flags      : {s['passed_with_flags']}",
            f"  rejected             : {s['rejected']}",
        ]
        for sev, rules in s["issues_by_severity_and_rule"].items():
            lines.append(f"  [{sev}]")
            lines += [f"    {rule}: {n}" for rule, n in sorted(rules.items())]
        for d in s["dataset_level_issues"]:
            lines.append(f"  [DATASET] {d}")
        return "\n".join(lines)


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def parse_ts(v: Any) -> datetime | None:
    if not isinstance(v, str):
        return None
    try:
        dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)  # assume UTC if no offset


# ---- record rules --------------------------------------------------------
# Each rule: (record, now) -> list[Issue]. AUTOFIX rules may mutate `record`.
Rule = Callable[[dict, datetime], list]


def rule_is_object(rec, now):
    return [] if isinstance(rec, dict) else [Issue("not_an_object", REJECT, f"record is {type(rec).__name__}, expected object")]


def rule_required_fields(rec, now):
    missing = [f for f in REQUIRED_FIELDS if rec.get(f) is None]
    return [Issue("missing_field", REJECT, f"missing/null: {', '.join(missing)}")] if missing else []


def rule_autofix_numeric_strings(rec, now):
    """'1001' -> 1001. Safe: lossless and unambiguous."""
    out = []
    for f in ("id", "organisation_id", "driver_id", "event_duration"):
        v = rec.get(f)
        if isinstance(v, str) and v.strip().lstrip("-").isdigit():
            rec[f] = int(v.strip())
            out.append(Issue("numeric_string", AUTOFIX, f"{f}: {v!r} -> {rec[f]}"))
    return out


def rule_autofix_event_name(rec, now):
    """' overspeeding ' / 'HARSH BRAKING' -> canonical spelling. Safe: case/whitespace only."""
    v = rec.get("event_name")
    if not isinstance(v, str):
        return []
    canon = {k.lower(): k for k in KNOWN_EVENTS}.get(" ".join(v.split()).lower())
    if canon and canon != v:
        rec["event_name"] = canon
        return [Issue("event_name_normalised", AUTOFIX, f"{v!r} -> {canon!r}")]
    return []


def rule_types(rec, now):
    out = []
    for f in ("id", "organisation_id", "driver_id"):
        if rec.get(f) is not None and not _is_int(rec[f]):
            out.append(Issue("bad_type", REJECT, f"{f} must be integer, got {type(rec[f]).__name__}: {rec[f]!r}"))
    d = rec.get("event_duration")
    if d is not None and (isinstance(d, bool) or not isinstance(d, (int, float))):
        out.append(Issue("bad_type", REJECT, f"event_duration must be numeric, got {d!r}"))
    return out


def rule_timestamp_parseable(rec, now):
    if rec.get("timestamp") is not None and parse_ts(rec["timestamp"]) is None:
        return [Issue("bad_timestamp", REJECT, f"unparseable timestamp {rec['timestamp']!r}")]
    return []


def rule_timestamp_future(rec, now):
    ts = parse_ts(rec.get("timestamp"))
    if ts and ts > now + FUTURE_TOLERANCE:
        return [Issue("future_timestamp", REJECT, f"{rec['timestamp']} is in the future (clock fault?)")]
    return []


def rule_timestamp_stale(rec, now):
    ts = parse_ts(rec.get("timestamp"))
    if ts and now - ts > MAX_AGE:
        return [Issue("stale_timestamp", FLAG, f"{rec['timestamp']} older than {MAX_AGE.days}d (late data or replay)")]
    return []


def rule_duration_positive(rec, now):
    d = rec.get("event_duration")
    if isinstance(d, (int, float)) and not isinstance(d, bool) and not d > 0:  # `not >` also catches NaN
        return [Issue("non_positive_duration", REJECT, f"event_duration={d}")]
    return []


def rule_duration_plausible(rec, now):
    d = rec.get("event_duration")
    if isinstance(d, (int, float)) and not isinstance(d, bool) and d > MAX_DURATION_S:
        return [Issue("implausible_duration", FLAG, f"event_duration={d}s > {MAX_DURATION_S}s")]
    return []


def rule_known_event(rec, now):
    v = rec.get("event_name")
    if isinstance(v, str) and v not in KNOWN_EVENTS:
        return [Issue("unknown_event_name", FLAG, f"{v!r}; new device firmware type? risk weight would default to 0")]
    return []


# order matters: autofix before type/range checks
RECORD_RULES: list[Rule] = [
    rule_is_object, rule_required_fields, rule_autofix_numeric_strings, rule_autofix_event_name,
    rule_types, rule_timestamp_parseable, rule_timestamp_future, rule_timestamp_stale,
    rule_duration_positive, rule_duration_plausible, rule_known_event,
]


# ---- loading -------------------------------------------------------------
def load_records(path: str) -> list:
    p = Path(path)
    if not p.exists():
        raise FileLevelError(f"file not found: {path}")
    if not p.is_file():
        raise FileLevelError(f"not a file: {path}")
    try:
        raw = p.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as e:
        raise FileLevelError(f"cannot read {path}: {e}") from e
    if not raw.strip():
        raise FileLevelError(f"file is empty: {path}")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        raise FileLevelError(f"invalid JSON ({e.msg} at line {e.lineno} col {e.colno})") from e
    if not isinstance(data, list):
        raise FileLevelError(f"top-level JSON must be an array of events, got {type(data).__name__}")
    if not data:
        raise FileLevelError("JSON array contains no events")
    return data


# ---- engine --------------------------------------------------------------
def validate(records: list, now: datetime | None = None) -> Report:
    now = now or datetime.now(timezone.utc)
    rep = Report(total=len(records))
    seen_ids: dict[Any, int] = {}
    driver_orgs: dict[Any, set] = defaultdict(set)

    for idx, rec in enumerate(records):
        original = json.loads(json.dumps(rec, default=str)) if isinstance(rec, dict) else rec
        issues: list[Issue] = []
        for rule in RECORD_RULES:
            if isinstance(rec, dict) or rule is rule_is_object:
                issues += rule(rec, now)
            if any(i.severity == REJECT for i in issues) and rule in (rule_is_object, rule_required_fields):
                break  # structural failure: later rules would raise or mislead

        # duplicate id (stateful, so done here rather than as a pure record rule)
        if isinstance(rec, dict) and rec.get("id") is not None and _is_int(rec["id"]):
            if rec["id"] in seen_ids:
                issues.append(Issue("duplicate_id", REJECT, f"id {rec['id']} already seen at index {seen_ids[rec['id']]}"))
            else:
                seen_ids[rec["id"]] = idx

        if any(i.severity == REJECT for i in issues):
            rep.rejected.append((idx, original, issues))
            continue
        if isinstance(rec, dict) and _is_int(rec.get("driver_id")) and _is_int(rec.get("organisation_id")):
            driver_orgs[rec["driver_id"]].add(rec["organisation_id"])
        if any(i.severity == FLAG for i in issues):
            rep.flagged.append((idx, [i for i in issues if i.severity == FLAG]))
        if any(i.severity == AUTOFIX for i in issues):
            rep.autofixed.append((idx, [i for i in issues if i.severity == AUTOFIX]))
        rep.clean.append(rec)

    # dataset-level checks: reported, never reject individual rows
    multi = {d: sorted(o) for d, o in driver_orgs.items() if len(o) > 1}
    if multi:
        rep.dataset_issues.append(
            f"{len(multi)} driver_id(s) appear under more than one organisation_id "
            f"(e.g. {dict(list(multi.items())[:3])}); is driver_id globally unique?")
    if rep.total and len(rep.rejected) / rep.total > 0.05:
        rep.dataset_issues.append(
            f"reject rate {len(rep.rejected) / rep.total:.1%} exceeds 5% - likely a systemic/upstream fault; consider failing the batch")
    return rep


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("path")
    ap.add_argument("--out", help="write JSON report here")
    ap.add_argument("--clean", help="write accepted (auto-fixed) records here")
    a = ap.parse_args(argv)
    try:
        records = load_records(a.path)
    except FileLevelError as e:
        print(f"FILE-LEVEL FAILURE: {e}", file=sys.stderr)
        return 1
    rep = validate(records)
    print(rep.render_text())
    if a.out:
        Path(a.out).write_text(json.dumps(rep.summary(), indent=2))
    if a.clean:
        Path(a.clean).write_text(json.dumps(rep.clean))
    return 2 if rep.rejected else 0


if __name__ == "__main__":
    sys.exit(main())
