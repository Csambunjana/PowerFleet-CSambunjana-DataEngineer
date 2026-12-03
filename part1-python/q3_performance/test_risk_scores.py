"""
test_risk_scores.py - the rewrite must produce EXACTLY what the original produces.  (Part 1, Q3b)

The brief says "preserve the same output format and correctness", so these tests compare the two functions with
==, not "approximately equal". That works because the rewrite adds numbers in the same order as the original.

Run:  pytest -q
"""
import json
from datetime import datetime

import pytest

from benchmark_risk_scores import make_events
from risk_scores import (calculate_rolling_risk_scores, calculate_rolling_risk_scores_original, score_events)

NOW = datetime(2025, 6, 1)


def write(tmp_path, events):
    path = tmp_path / "events.json"
    path.write_text(json.dumps(events))
    return str(path)


def event(driver, when, name="Overspeeding", duration=10, event_id=0):
    return {"id": event_id, "timestamp": when, "organisation_id": 101, "driver_id": driver,
            "event_name": name, "event_duration": duration}


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_identical_to_original_on_random_data(tmp_path, seed):
    """About half of the generated events are outside the window, and some have an unweighted name."""
    path = write(tmp_path, make_events(3_000, 60, NOW, seed))
    assert calculate_rolling_risk_scores(path, 30, NOW) == calculate_rolling_risk_scores_original(path, 30, NOW)


def test_driver_with_no_events_in_window_still_appears_with_zeros(tmp_path):
    """The original lists every driver in the file. The rewrite must too."""
    path = write(tmp_path, [event(1, "2025-05-30T10:00:00.000Z"), event(2, "2020-01-01T00:00:00.000Z")])
    result = calculate_rolling_risk_scores(path, 30, NOW)
    assert result[2] == {"total_risk_score": 0, "event_count": 0, "daily_scores": {}, "highest_risk_day": None}
    assert result == calculate_rolling_risk_scores_original(path, 30, NOW)


def test_unweighted_event_name_adds_only_its_duration(tmp_path):
    """'Tailgating' has no weight: weight 0, but the duration term still counts (10 s * 0.01 = 0.1)."""
    path = write(tmp_path, [event(1, "2025-05-30T10:00:00.000Z", name="Tailgating", duration=10)])
    assert calculate_rolling_risk_scores(path, 30, NOW)[1]["total_risk_score"] == 0.1


def test_tie_for_highest_risk_day_goes_to_the_day_seen_first(tmp_path):
    events = [event(1, "2025-05-29T10:00:00.000Z", event_id=1), event(1, "2025-05-30T10:00:00.000Z", event_id=2)]
    path = write(tmp_path, events)
    assert calculate_rolling_risk_scores(path, 30, NOW)[1]["highest_risk_day"] == "2025-05-29"
    assert calculate_rolling_risk_scores(path, 30, NOW) == calculate_rolling_risk_scores_original(path, 30, NOW)


def test_window_boundary_is_inclusive_like_the_original(tmp_path):
    """An event exactly `window_days` old is inside the window (the original uses >=)."""
    path = write(tmp_path, [event(1, "2025-05-02T00:00:00.000Z")])     # exactly 30 days before NOW
    assert calculate_rolling_risk_scores(path, 30, NOW)[1]["event_count"] == 1


def test_score_events_works_without_a_file():
    """The pure function can be used on data already in memory."""
    result = score_events([event(7, "2025-05-30T10:00:00.000Z", duration=100)], 30, NOW)
    assert result[7]["total_risk_score"] == 4.0                         # weight 3 + 100 * 0.01
