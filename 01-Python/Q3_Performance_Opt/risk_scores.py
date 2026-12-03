"""
risk_scores.py - rolling risk score per driver: the original (slow) version and the optimised one.  (Part 1, Q3)

    calculate_rolling_risk_scores_original()   the function from the brief, kept only for comparison
    calculate_rolling_risk_scores()            the rewrite. SAME signature and SAME output, plus an optional `now`

OUTPUT FORMAT (unchanged), one entry per driver:
    {driver_id: {"total_risk_score": float (2 dp), "event_count": int,
                 "daily_scores": {"YYYY-MM-DD": float}, "highest_risk_day": "YYYY-MM-DD" | None}}

WHAT WAS SLOW, IN ONE SENTENCE
    For every driver (D of them) the original re-reads every event (N of them) just to pick out that driver's
    events, so it does D x N comparisons: 5,000 x 100,000 = 500 million. The rewrite reads the events once.

WHAT THE REWRITE DELIBERATELY KEEPS (so results are identical, not just "close")
    - Every driver in the file appears in the output, even one with no events inside the window.
    - An event name with no weight (for example "Tailgating") adds weight 0 but still adds its duration term.
    - Events are added in file order, using the same arithmetic, so the floating-point totals are bit-identical.
    - highest_risk_day: on a tie, the day seen first wins (max() returns the first maximum).

The only addition is the optional `now` argument. The original used datetime.now() internally, which makes it
impossible to test or to reproduce a result. `now` defaults to datetime.now(), so existing callers are unaffected.

Run the tests:        pytest -q
Run the comparison:   python benchmark_risk_scores.py
"""
import json
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Optional

# Weights from the brief. Module-level so they are built once, not once per call.
RISK_WEIGHTS = {
    "Overspeeding": 3,
    "Harsh Braking": 2,
    "Harsh Cornering": 1,
    "Harsh Acceleration": 1,
}

# Longer events are riskier: each second of duration adds this much to the score. (From the original.)
DURATION_FACTOR = 0.01


# =====================================================================================================
# ORIGINAL: copied from the brief. The ONLY change is the `now` parameter (see the module docstring).
# =====================================================================================================
def calculate_rolling_risk_scores_original(events_file: str, window_days: int = 30,
                                           now: Optional[datetime] = None) -> dict:
    with open(events_file, "r") as f:
        events = json.load(f)

    drivers = set()
    for event in events:                                        # O(N): fine
        drivers.add(event["driver_id"])

    results = {}
    cutoff = (now or datetime.now()) - timedelta(days=window_days)

    for driver_id in drivers:                                   # D iterations ...
        driver_events = []
        for event in events:                                    # ... each scanning ALL N events: O(D x N). THE BOTTLENECK.
            if event["driver_id"] == driver_id:
                event_time = datetime.fromisoformat(event["timestamp"].rstrip("Z"))
                if event_time >= cutoff:
                    driver_events.append(event)

        total_score = 0
        for event in driver_events:                             # pass 2 over this driver's events
            event_name = event["event_name"]
            if event_name in RISK_WEIGHTS:
                total_score += RISK_WEIGHTS[event_name]
            total_score += event["event_duration"] * DURATION_FACTOR

        daily_scores = defaultdict(float)
        for event in driver_events:                             # pass 3 over the same events
            day = event["timestamp"][:10]
            weight = RISK_WEIGHTS.get(event["event_name"], 0)
            daily_scores[day] += weight + event["event_duration"] * DURATION_FACTOR

        results[driver_id] = {
            "total_risk_score": round(total_score, 2),
            "event_count": len(driver_events),
            "daily_scores": dict(daily_scores),
            "highest_risk_day": max(daily_scores, key=daily_scores.get) if daily_scores else None,
        }
    return results


# =====================================================================================================
# OPTIMISED
# =====================================================================================================
def calculate_rolling_risk_scores(events_file: str, window_days: int = 30,
                                  now: Optional[datetime] = None) -> dict:
    """Same result as the original, in O(N) instead of O(D x N)."""
    with open(events_file, "r") as f:
        events = json.load(f)
    return score_events(events, window_days, now)


def score_events(events: list, window_days: int = 30, now: Optional[datetime] = None) -> dict:
    """The scoring logic on an already-loaded list of events. Separate from the file reading so it can be
    tested and benchmarked without touching the disk."""
    cutoff = (now or datetime.now()) - timedelta(days=window_days)

    # OPTIMISATION 1 (the one that matters): ONE pass over the events, accumulating into per-driver dicts.
    # A driver's total, count and daily scores are updated as each of that driver's events goes by, so we never
    # have to go back and search for them. This removes the D x N term entirely: the work is now O(N).
    totals: dict = {}
    counts: dict = {}
    daily: dict = {}

    # OPTIMISATION 2 (micro): look things up once, outside the loop, instead of on every iteration.
    weights_get = RISK_WEIGHTS.get
    parse = datetime.fromisoformat

    for event in events:
        driver_id = event["driver_id"]

        # Register the driver on first sight, BEFORE the window check, so a driver whose events are all
        # outside the window still appears in the output with zeros (the original does this too).
        if driver_id not in totals:
            totals[driver_id] = 0
            counts[driver_id] = 0
            daily[driver_id] = defaultdict(float)

        timestamp = event["timestamp"]
        if parse(timestamp.rstrip("Z")) < cutoff:
            continue

        weight = weights_get(event["event_name"], 0)
        duration_score = event["event_duration"] * DURATION_FACTOR

        # OPTIMISATION 3 (minor): compute weight and duration once and use them for BOTH the total and the daily
        # breakdown. The original recomputed them in two separate loops. The two additions to the total stay
        # separate, in the original order, so the floating-point result is identical to the original's.
        if event["event_name"] in RISK_WEIGHTS:
            totals[driver_id] += weight
        totals[driver_id] += duration_score
        counts[driver_id] += 1
        daily[driver_id][timestamp[:10]] += weight + duration_score

    # Build the output in the original format.
    results = {}
    for driver_id, total in totals.items():
        days = daily[driver_id]
        results[driver_id] = {
            "total_risk_score": round(total, 2),
            "event_count": counts[driver_id],
            "daily_scores": dict(days),
            "highest_risk_day": max(days, key=days.get) if days else None,
        }
    return results
