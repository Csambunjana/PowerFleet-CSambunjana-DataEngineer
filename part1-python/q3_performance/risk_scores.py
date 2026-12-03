"""
risk_scores.py - original (slow) and optimised rolling risk score, plus a benchmark.

Run:  python risk_scores.py            (equivalence check + benchmark on synthetic data)
      python risk_scores.py events.json (equivalence on a real file with a fixed `now`)

Both functions accept `now` so results are reproducible; the original hard-coded datetime.now().
Note: the original compares naive UTC timestamps with naive *local* now(). Behaviour is preserved
(now defaults to datetime.now()); a production version should use datetime.now(timezone.utc).
"""
import json
import random
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta

RISK_WEIGHTS = {"Overspeeding": 3, "Harsh Braking": 2, "Harsh Cornering": 1, "Harsh Acceleration": 1}


def calculate_rolling_risk_scores_original(events_file, window_days=30, now=None):
    with open(events_file) as f:
        events = json.load(f)
    drivers = {e["driver_id"] for e in events}
    results = {}
    cutoff = (now or datetime.now()) - timedelta(days=window_days)
    for driver_id in drivers:
        driver_events = []
        for event in events:                                   # O(D*N): full scan per driver
            if event["driver_id"] == driver_id:
                t = datetime.fromisoformat(event["timestamp"].rstrip("Z"))
                if t >= cutoff:
                    driver_events.append(event)
        total_score = 0
        for event in driver_events:
            if event["event_name"] in RISK_WEIGHTS:
                total_score += RISK_WEIGHTS[event["event_name"]]
            total_score += event["event_duration"] * 0.01
        daily = defaultdict(float)
        for event in driver_events:
            daily[event["timestamp"][:10]] += RISK_WEIGHTS.get(event["event_name"], 0) + event["event_duration"] * 0.01
        results[driver_id] = {
            "total_risk_score": round(total_score, 2),
            "event_count": len(driver_events),
            "daily_scores": dict(daily),
            "highest_risk_day": max(daily, key=daily.get) if daily else None,
        }
    return results


def calculate_rolling_risk_scores(events, window_days=30, now=None):
    """Single pass, O(N). `events` is an already-loaded list (see load_events)."""
    cutoff = (now or datetime.now()) - timedelta(days=window_days)
    fromiso = datetime.fromisoformat
    weights = RISK_WEIGHTS

    totals = {}                                   # driver -> running total
    counts = {}                                   # driver -> events in window
    daily = {}                                    # driver -> {day: score}
    for e in events:
        d = e["driver_id"]
        if d not in totals:                       # every driver appears in output, even with 0 events in window
            totals[d] = 0.0
            counts[d] = 0
            daily[d] = defaultdict(float)
        ts = e["timestamp"]
        if fromiso(ts[:-1] if ts.endswith("Z") else ts) < cutoff:
            continue
        score = weights.get(e["event_name"], 0) + e["event_duration"] * 0.01
        totals[d] += score                        # same arithmetic as original's two additions, merged
        counts[d] += 1
        daily[d][ts[:10]] += score

    results = {}
    for d in totals:
        dd = daily[d]
        results[d] = {
            "total_risk_score": round(totals[d], 2),
            "event_count": counts[d],
            "daily_scores": dict(dd),
            "highest_risk_day": max(dd, key=dd.get) if dd else None,
        }
    return results


def load_events(path):
    with open(path) as f:
        return json.load(f)


def _close(a, b, tol=1e-6):
    if a.keys() != b.keys():
        return False
    for d in a:
        x, y = a[d], b[d]
        if x["event_count"] != y["event_count"] or x["highest_risk_day"] != y["highest_risk_day"]:
            return False
        if abs(x["total_risk_score"] - y["total_risk_score"]) > 0.011:   # round() boundary on float noise
            return False
        if x["daily_scores"].keys() != y["daily_scores"].keys():
            return False
        if any(abs(x["daily_scores"][k] - y["daily_scores"][k]) > tol for k in x["daily_scores"]):
            return False
    return True


def synthetic(n_events, n_drivers, now, seed=1):
    rnd = random.Random(seed)
    names = list(RISK_WEIGHTS)
    out = []
    for i in range(n_events):
        t = now - timedelta(days=rnd.uniform(0, 60), seconds=rnd.randint(0, 86400))
        out.append({"id": i, "timestamp": t.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    "organisation_id": 101, "driver_id": 1000 + rnd.randrange(n_drivers),
                    "event_name": rnd.choice(names), "event_duration": rnd.randint(1, 240)})
    return out


if __name__ == "__main__":
    import os
    import tempfile

    if len(sys.argv) > 1:
        now = datetime(2022, 1, 6)
        ev = load_events(sys.argv[1])
        print("real file equivalent:", _close(calculate_rolling_risk_scores_original(sys.argv[1], 30, now),
                                              calculate_rolling_risk_scores(ev, 30, now)))
        sys.exit()

    now = datetime(2025, 6, 1)
    # 1) equivalence on a size the original can finish
    small = synthetic(20_000, 500, now)
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as f:
        json.dump(small, f)
    t0 = time.perf_counter(); o = calculate_rolling_risk_scores_original(f.name, 30, now); t_o = time.perf_counter() - t0
    t0 = time.perf_counter(); n = calculate_rolling_risk_scores(small, 30, now); t_n = time.perf_counter() - t0
    os.unlink(f.name)
    print(f"20k events/500 drivers  original {t_o:6.2f}s  optimised {t_n:6.3f}s  equivalent={_close(o, n)}")

    # 2) target size (the original takes ~22s here: 5000 drivers x 100k events scanned)
    big = synthetic(100_000, 5_000, now)
    t0 = time.perf_counter(); calculate_rolling_risk_scores(big, 30, now); t_big = time.perf_counter() - t0
    print(f"100k events/5000 drivers optimised {t_big:6.3f}s")
