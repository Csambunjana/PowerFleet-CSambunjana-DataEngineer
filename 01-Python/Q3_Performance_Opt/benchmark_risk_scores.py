"""
benchmark_risk_scores.py - timing and equivalence check for Q3.

    python benchmark_risk_scores.py                      # synthetic data, three versions timed
    python benchmark_risk_scores.py path/to/events.json  # also check equality on a real file

THREE VERSIONS ARE TIMED, to show what each optimisation is actually worth:
    original        the function from the brief                         O(D x N)
    grouped_only    Optimisation 1 ONLY: group events by driver first,   O(N)
                    then run the original's three loops per driver
    optimised       the full rewrite (optimisations 1, 2 and 3)          O(N)
"""
import json
import os
import random
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timedelta

from risk_scores import (DURATION_FACTOR, RISK_WEIGHTS, calculate_rolling_risk_scores,
                         calculate_rolling_risk_scores_original, score_events)


def make_events(n_events: int, n_drivers: int, now: datetime, seed: int = 1) -> list:
    """Synthetic events spread over the 60 days before `now`, so about half fall inside a 30-day window."""
    rnd = random.Random(seed)
    names = list(RISK_WEIGHTS) + ["Tailgating"]           # includes a name with no weight, to exercise that path
    events = []
    for i in range(n_events):
        when = now - timedelta(days=rnd.uniform(0, 60), seconds=rnd.randint(0, 86400))
        events.append({
            "id": i, "timestamp": when.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            "organisation_id": 101, "driver_id": 1000 + rnd.randrange(n_drivers),
            "event_name": rnd.choice(names), "event_duration": rnd.randint(1, 240),
        })
    return events


def grouped_only(events: list, window_days: int, now: datetime) -> dict:
    """Optimisation 1 only: bucket events by driver in one pass, then reuse the ORIGINAL per-driver code."""
    cutoff = now - timedelta(days=window_days)
    by_driver = defaultdict(list)
    for event in events:
        by_driver[event["driver_id"]].append(event)

    results = {}
    for driver_id, driver_all in by_driver.items():
        driver_events = [e for e in driver_all if datetime.fromisoformat(e["timestamp"].rstrip("Z")) >= cutoff]
        total_score = 0
        for event in driver_events:
            if event["event_name"] in RISK_WEIGHTS:
                total_score += RISK_WEIGHTS[event["event_name"]]
            total_score += event["event_duration"] * DURATION_FACTOR
        daily_scores = defaultdict(float)
        for event in driver_events:
            daily_scores[event["timestamp"][:10]] += RISK_WEIGHTS.get(event["event_name"], 0) + event["event_duration"] * DURATION_FACTOR
        results[driver_id] = {
            "total_risk_score": round(total_score, 2), "event_count": len(driver_events),
            "daily_scores": dict(daily_scores),
            "highest_risk_day": max(daily_scores, key=daily_scores.get) if daily_scores else None,
        }
    return results


def timed(fn, *args):
    start = time.perf_counter()
    result = fn(*args)
    return result, time.perf_counter() - start


def main() -> None:
    now = datetime(2025, 6, 1)

    if len(sys.argv) > 1:   # a real file: it is from 2022, so pin `now` next to it
        if not os.path.isfile(sys.argv[1]):
            sys.exit(f"Not a file: {sys.argv[1]!r}\n"
                     "Pass the path to events.json, or run with no arguments for the synthetic benchmark.\n"
                     "(If you pasted a command with a trailing '# comment', zsh passed the comment as an argument.)")
        real_now = datetime(2022, 1, 6)
        a = calculate_rolling_risk_scores_original(sys.argv[1], 30, real_now)
        b = calculate_rolling_risk_scores(sys.argv[1], 30, real_now)
        print(f"real file {sys.argv[1]}: identical = {a == b}")

    for n_events, n_drivers in [(20_000, 500), (100_000, 5_000)]:
        events = make_events(n_events, n_drivers, now)
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
            json.dump(events, f)

        original, t_original = timed(calculate_rolling_risk_scores_original, f.name, 30, now)
        grouped, t_grouped = timed(grouped_only, events, 30, now)
        # Fair comparison: grouped_only and score_events both start from events already in memory.
        optimised, t_optimised = timed(score_events, events, 30, now)
        # The public function also reads the file; time it separately to show the end-to-end cost.
        _, t_end_to_end = timed(calculate_rolling_risk_scores, f.name, 30, now)

        print(f"\n{n_events:,} events, {n_drivers:,} drivers")
        print(f"  original (reads file + scores)         {t_original:8.3f} s")
        print(f"  grouped_only (scoring only)            {t_grouped:8.3f} s   <- optimisation 1")
        print(f"  optimised score_events (scoring only)  {t_optimised:8.3f} s   <- optimisations 1+2+3")
        print(f"  optimised function (reads file + scores) {t_end_to_end:6.3f} s   <- what a caller sees")
        print(f"  identical to original: grouped_only={grouped == original}  optimised={optimised == original}")


if __name__ == "__main__":
    main()
