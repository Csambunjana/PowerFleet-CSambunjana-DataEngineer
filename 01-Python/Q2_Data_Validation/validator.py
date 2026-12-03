"""
validator.py - validation framework for hourly events.json files  (Part 1, Q2b)

WHAT "CLEAN" MEANS HERE  (the business never defined it, so this is my definition)
    A record is clean if we can:
        1. ATTRIBUTE it     - it has an organisation and a driver, as integers;
        2. PLACE it in time - it has a timestamp we can parse, and that is not in the future;
        3. COUNT it once    - its id has not been seen before in this file;
        4. TRUST its numbers - the duration is a positive number.
    These four are exactly what the downstream reports and risk scores depend on. A record that fails one
    of them would silently corrupt a report, so it is REJECTED. Anything that is merely suspicious is
    FLAGGED, because dropping a real safety event is worse than keeping a doubtful one for a human to see.

THE THREE SEVERITIES
    REJECT   the record is unusable. Excluded from the clean output, listed in the report with the reason.
    AUTOFIX  the record is repaired in a lossless, unambiguous way. Kept; the change is listed in the report.
    FLAG     the record is kept unchanged, but listed for a human to look at.

FILE-LEVEL FAILURES
    If the input cannot be validated at all (missing, empty, not JSON, not a list), we stop with a clear
    message instead of a traceback. See load_records().

EXIT CODES (so a scheduler such as Airflow can tell the cases apart)
    0 = every record accepted      1 = the file itself is unusable      2 = some records were rejected

USAGE
    python validator.py events.json [--out report.json] [--clean clean.json] [--as-of 2022-01-06]
    --as-of sets "today" for the stale/future checks. Use it for old files such as the 2022 sample.

HOW TO ADD A RULE
    Write a function  rule_xxx(record, now) -> list[Issue]  and add it to CONTENT_RULES. Done.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable


class Severity(str, Enum):
    REJECT = "REJECT"
    AUTOFIX = "AUTOFIX"
    FLAG = "FLAG"


# ----------------------------------------------------------------------------------------------------
# Configuration. Every number here is a judgement call; the reason is next to it.
# ----------------------------------------------------------------------------------------------------
REQUIRED_FIELDS = ("id", "timestamp", "organisation_id", "driver_id", "event_name", "event_duration")

# The four event types in the data. An unknown name is FLAGGED, not rejected: a new firmware version may
# legitimately add a type, and rejecting would lose real events. (Downstream, an unknown type gets a risk
# weight of 0, i.e. silently "safe", which is why a human should see it.)
KNOWN_EVENTS = {"Harsh Braking", "Harsh Acceleration", "Harsh Cornering", "Overspeeding"}

# One harsh event lasting over an hour is almost certainly a device fault. The sample maximum is 240 s.
# The unit (seconds) is an assumption; the brief does not say.
MAX_PLAUSIBLE_DURATION_S = 3600

# Device clocks drift. Allow a little slack before calling a timestamp "in the future".
FUTURE_TOLERANCE = timedelta(minutes=5)

# Data older than this arrives late (offline device) or is a replay. Flagged, not rejected.
MAX_AGE = timedelta(days=30)

# If more than this share of records is rejected, the cause is probably upstream (a producer bug),
# not individual bad records. Reported at dataset level so the batch can be failed deliberately.
SYSTEMIC_REJECT_RATE = 0.05


@dataclass
class Issue:
    """One finding about one record."""
    rule: str
    severity: Severity
    message: str


# A rule looks at a record and returns zero or more Issues. AUTOFIX rules may edit the record.
Rule = Callable[[dict, datetime], "list[Issue]"]


# ----------------------------------------------------------------------------------------------------
# STAGE 1: structural rules. If one of these rejects, we stop for that record, because the content rules
# assume a dict with all the fields and would crash or give misleading messages otherwise.
# ----------------------------------------------------------------------------------------------------
def rule_is_object(rec: Any, now: datetime) -> list[Issue]:
    """Each array element must be a JSON object. (Real feeds contain nulls and stray strings.)"""
    if isinstance(rec, dict):
        return []
    return [Issue("not_an_object", Severity.REJECT, f"record is {type(rec).__name__}, expected an object")]


def rule_required_fields(rec: dict, now: datetime) -> list[Issue]:
    """All six fields must be present and not null. Without them we cannot attribute or place the event."""
    missing = [f for f in REQUIRED_FIELDS if rec.get(f) is None]
    if missing:
        return [Issue("missing_field", Severity.REJECT, f"missing or null: {', '.join(missing)}")]
    return []


STRUCTURAL_RULES: list[Rule] = [rule_is_object, rule_required_fields]


# ----------------------------------------------------------------------------------------------------
# STAGE 2: content rules. ORDER MATTERS: the AUTOFIX rules run first so that the type and range checks
# see the repaired values (for example "1001" becomes 1001 before we check it is an integer).
# ----------------------------------------------------------------------------------------------------
def _is_int(value: Any) -> bool:
    # bool is a subclass of int in Python, so True would otherwise pass as an id.
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def parse_timestamp(value: Any) -> datetime | None:
    """Parse an ISO-8601 string such as 2022-01-04T13:11:51.000Z. Returns None if it cannot be parsed.
    A timestamp without a timezone is assumed to be UTC (the platform stores UTC)."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))  # fromisoformat rejects a bare "Z" on older Pythons
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def rule_autofix_numeric_strings(rec: dict, now: datetime) -> list[Issue]:
    """AUTOFIX: "1001" -> 1001. Lossless and unambiguous, and common when a producer serialises ids as text."""
    issues = []
    for name in ("id", "organisation_id", "driver_id", "event_duration"):
        value = rec.get(name)
        if isinstance(value, str) and value.strip().lstrip("-").isdigit():
            rec[name] = int(value.strip())
            issues.append(Issue("numeric_string", Severity.AUTOFIX, f"{name}: {value!r} -> {rec[name]}"))
    return issues


def rule_autofix_event_name(rec: dict, now: datetime) -> list[Issue]:
    """AUTOFIX: " overspeeding " / "HARSH BRAKING" -> the canonical spelling.
    Only case and whitespace are repaired. We never guess a different word. (This is the Q1 bug class.)"""
    value = rec.get("event_name")
    if not isinstance(value, str):
        return []
    canonical = {name.lower(): name for name in KNOWN_EVENTS}.get(" ".join(value.split()).lower())
    if canonical and canonical != value:
        rec["event_name"] = canonical
        return [Issue("event_name_normalised", Severity.AUTOFIX, f"{value!r} -> {canonical!r}")]
    return []


def rule_types(rec: dict, now: datetime) -> list[Issue]:
    """REJECT wrong types: ids must be integers and the duration a number. Otherwise grouping and sums break."""
    issues = []
    for name in ("id", "organisation_id", "driver_id"):
        if not _is_int(rec[name]):
            issues.append(Issue("bad_type", Severity.REJECT, f"{name} must be an integer, got {rec[name]!r}"))
    if not _is_number(rec["event_duration"]):
        issues.append(Issue("bad_type", Severity.REJECT, f"event_duration must be a number, got {rec['event_duration']!r}"))
    return issues


def rule_timestamp_parseable(rec: dict, now: datetime) -> list[Issue]:
    """REJECT an unparseable timestamp. Without it the event cannot be placed on any day or window."""
    if parse_timestamp(rec["timestamp"]) is None:
        return [Issue("bad_timestamp", Severity.REJECT, f"cannot parse timestamp {rec['timestamp']!r}")]
    return []


def rule_timestamp_not_in_future(rec: dict, now: datetime) -> list[Issue]:
    """REJECT a timestamp in the future (beyond a small tolerance): a device clock fault. Such events would
    land in the wrong day, or never fall in any 'last 30 days' window."""
    ts = parse_timestamp(rec["timestamp"])
    if ts and ts > now + FUTURE_TOLERANCE:
        return [Issue("future_timestamp", Severity.REJECT, f"{rec['timestamp']} is in the future")]
    return []


def rule_timestamp_not_stale(rec: dict, now: datetime) -> list[Issue]:
    """FLAG a timestamp older than MAX_AGE: late-arriving data or a replay. Real events, so kept."""
    ts = parse_timestamp(rec["timestamp"])
    if ts and now - ts > MAX_AGE:
        return [Issue("stale_timestamp", Severity.FLAG, f"{rec['timestamp']} is older than {MAX_AGE.days} days")]
    return []


def rule_duration_positive(rec: dict, now: datetime) -> list[Issue]:
    """REJECT zero, negative or NaN durations: the event has no meaning and would distort averages.
    `not value > 0` (rather than `value <= 0`) also catches NaN, because NaN compares False to everything."""
    value = rec["event_duration"]
    if _is_number(value) and not value > 0:
        return [Issue("non_positive_duration", Severity.REJECT, f"event_duration={value}")]
    return []


def rule_duration_plausible(rec: dict, now: datetime) -> list[Issue]:
    """FLAG an implausibly long duration. Could be a real event or a stuck sensor, so a human decides."""
    value = rec["event_duration"]
    if _is_number(value) and value > MAX_PLAUSIBLE_DURATION_S:
        return [Issue("implausible_duration", Severity.FLAG, f"event_duration={value}s exceeds {MAX_PLAUSIBLE_DURATION_S}s")]
    return []


def rule_known_event_name(rec: dict, now: datetime) -> list[Issue]:
    """FLAG an event type we do not know (after the autofix has tidied case and spaces)."""
    value = rec["event_name"]
    if isinstance(value, str) and value not in KNOWN_EVENTS:
        return [Issue("unknown_event_name", Severity.FLAG, f"{value!r} is not one of {sorted(KNOWN_EVENTS)}")]
    return []


CONTENT_RULES: list[Rule] = [
    rule_autofix_numeric_strings,
    rule_autofix_event_name,
    rule_types,
    rule_timestamp_parseable,
    rule_timestamp_not_in_future,
    rule_timestamp_not_stale,
    rule_duration_positive,
    rule_duration_plausible,
    rule_known_event_name,
]


# ----------------------------------------------------------------------------------------------------
# File loading: handles "missing, empty, or not valid JSON" (Q2b requirement).
# ----------------------------------------------------------------------------------------------------
class FileLevelError(Exception):
    """The input as a whole cannot be validated. The message is meant to be shown to a person."""


def load_records(path: str) -> list:
    p = Path(path)
    if not p.exists():
        raise FileLevelError(f"file not found: {path}")
    if not p.is_file():
        raise FileLevelError(f"not a file: {path}")
    try:
        raw = p.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise FileLevelError(f"cannot read {path}: {exc}") from exc
    if not raw.strip():
        raise FileLevelError(f"file is empty: {path}")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise FileLevelError(f"invalid JSON ({exc.msg} at line {exc.lineno}, column {exc.colno})") from exc
    if not isinstance(data, list):
        raise FileLevelError(f"top level must be an array of events, got {type(data).__name__}")
    if not data:
        raise FileLevelError("the JSON array contains no events")
    return data


# ----------------------------------------------------------------------------------------------------
# Report
# ----------------------------------------------------------------------------------------------------
@dataclass
class Report:
    total: int = 0
    accepted: list = field(default_factory=list)       # records that go forward (after any autofix)
    rejected: list = field(default_factory=list)       # (index, original record, [Issue])
    flagged: list = field(default_factory=list)        # (index, [Issue])
    autofixed: list = field(default_factory=list)      # (index, [Issue])
    clean_count: int = 0                               # accepted with no issue at all
    dataset_issues: list = field(default_factory=list)

    def summary(self) -> dict:
        """Machine-readable summary (this is what --out writes)."""
        by_rule: dict[str, Counter] = defaultdict(Counter)
        for _, _, issues in self.rejected:
            for issue in issues:
                by_rule[issue.severity.value][issue.rule] += 1
        for bucket in (self.flagged, self.autofixed):
            for _, issues in bucket:
                for issue in issues:
                    by_rule[issue.severity.value][issue.rule] += 1
        return {
            "total_records": self.total,
            "accepted": len(self.accepted),
            "accepted_clean": self.clean_count,
            "accepted_with_autofix": len(self.autofixed),   # a record can be both autofixed and flagged,
            "accepted_with_flags": len(self.flagged),       # so these two can overlap
            "rejected": len(self.rejected),
            "issues_by_severity_and_rule": {sev: dict(rules) for sev, rules in by_rule.items()},
            "dataset_level_issues": self.dataset_issues,
            "first_rejections": [
                {"index": i, "record": r, "issues": [{"rule": x.rule, "message": x.message} for x in iss]}
                for i, r, iss in self.rejected[:10]
            ],
            "first_flags": [
                {"index": i, "issues": [{"rule": x.rule, "message": x.message} for x in iss]}
                for i, iss in self.flagged[:10]
            ],
        }

    def render_text(self) -> str:
        """Human-readable report: what passed, what failed, and why."""
        s = self.summary()
        lines = [
            "VALIDATION REPORT",
            f"  total records          : {s['total_records']}",
            f"  PASSED  (accepted)     : {s['accepted']}",
            f"      clean              : {s['accepted_clean']}",
            f"      auto-fixed         : {s['accepted_with_autofix']}",
            f"      flagged for review : {s['accepted_with_flags']}",
            f"  FAILED  (rejected)     : {s['rejected']}",
        ]
        for severity, rules in s["issues_by_severity_and_rule"].items():
            lines.append(f"  [{severity}] findings by rule")
            lines += [f"      {rule}: {count}" for rule, count in sorted(rules.items())]
        for issue in s["dataset_level_issues"]:
            lines.append(f"  [DATASET] {issue}")
        for rej in s["first_rejections"][:5]:
            why = "; ".join(x["message"] for x in rej["issues"])
            lines.append(f"  rejected #{rej['index']}: {why}")
        return "\n".join(lines)


# ----------------------------------------------------------------------------------------------------
# Engine
# ----------------------------------------------------------------------------------------------------
def validate(records: list, now: datetime | None = None) -> Report:
    """Validate every record. `now` is injectable so tests (and old files) get deterministic results."""
    now = now or datetime.now(timezone.utc)
    report = Report(total=len(records))
    first_index_of_id: dict[int, int] = {}
    orgs_by_driver: dict[int, set] = defaultdict(set)

    for index, original in enumerate(records):
        issues: list[Issue] = []

        # Stage 1: structure. Work on a copy so autofix never edits the caller's data and the original
        # record is still available to show in a rejection.
        record = dict(original) if isinstance(original, dict) else original
        for rule in STRUCTURAL_RULES:
            issues += rule(record, now)
            if any(i.severity is Severity.REJECT for i in issues):
                break  # no point running further structural rules on something that is not a usable object

        # Stage 2: content rules, only if the structure is sound.
        if not any(i.severity is Severity.REJECT for i in issues):
            for rule in CONTENT_RULES:
                issues += rule(record, now)

            # Duplicate ids need memory across records, so they are checked here rather than in a rule.
            # The FIRST occurrence wins; later ones are rejected (device retries repeat the same id).
            if _is_int(record["id"]):
                if record["id"] in first_index_of_id:
                    issues.append(Issue("duplicate_id", Severity.REJECT,
                                        f"id {record['id']} already seen at index {first_index_of_id[record['id']]}"))
                else:
                    first_index_of_id[record["id"]] = index

        if any(i.severity is Severity.REJECT for i in issues):
            report.rejected.append((index, original, issues))
            continue

        # Accepted from here on.
        report.accepted.append(record)
        flags = [i for i in issues if i.severity is Severity.FLAG]
        fixes = [i for i in issues if i.severity is Severity.AUTOFIX]
        if flags:
            report.flagged.append((index, flags))
        if fixes:
            report.autofixed.append((index, fixes))
        if not issues:
            report.clean_count += 1
        if _is_int(record["driver_id"]) and _is_int(record["organisation_id"]):
            orgs_by_driver[record["driver_id"]].add(record["organisation_id"])

    # Dataset-level findings: facts about the file as a whole. They never reject a single record.
    shared = {d: sorted(o) for d, o in orgs_by_driver.items() if len(o) > 1}
    if shared:
        sample = dict(list(shared.items())[:3])
        report.dataset_issues.append(
            f"{len(shared)} driver_id value(s) appear under more than one organisation_id, e.g. {sample}. "
            "Is driver_id unique only within an organisation? If so, never join on driver_id alone.")
    if report.total and len(report.rejected) / report.total > SYSTEMIC_REJECT_RATE:
        report.dataset_issues.append(
            f"reject rate {len(report.rejected) / report.total:.1%} is above {SYSTEMIC_REJECT_RATE:.0%}: "
            "probably an upstream fault, consider failing the whole batch.")
    return report


# ----------------------------------------------------------------------------------------------------
# Command line
# ----------------------------------------------------------------------------------------------------
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate an events.json file.")
    parser.add_argument("path")
    parser.add_argument("--out", help="write the JSON report to this file")
    parser.add_argument("--clean", help="write the accepted (auto-fixed) records to this file")
    parser.add_argument("--as-of", help="treat this date (YYYY-MM-DD) as 'today' for the stale/future checks")
    args = parser.parse_args(argv)

    now = None
    if args.as_of:
        now = datetime.fromisoformat(args.as_of).replace(tzinfo=timezone.utc)

    try:
        records = load_records(args.path)
    except FileLevelError as exc:
        print(f"FILE-LEVEL FAILURE: {exc}", file=sys.stderr)
        return 1

    report = validate(records, now)
    print(report.render_text())
    if args.out:
        Path(args.out).write_text(json.dumps(report.summary(), indent=2))
    if args.clean:
        Path(args.clean).write_text(json.dumps(report.accepted))
    return 2 if report.rejected else 0


if __name__ == "__main__":
    sys.exit(main())
