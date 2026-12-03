"""
test_event_processor.py - three targeted tests for event_processor.py  (Part 1, Q1c)

WHY THESE THREE
    Each test is end-to-end on tiny, hand-checkable data, and each one fails on the ORIGINAL script for the
    reason it was written. Together they cover all six bugs listed in event_processor_fixed.py:

        test_overspeeding_report_is_correct_for_every_org   -> bugs 1, 2, 3
        test_org_without_overspeeding_is_reported_not_lost  -> bugs 4, 6
        test_summary_stats_accepts_raw_events               -> bug 5

HOW TO RUN
    Against the fixed script (default):        pytest -q
    Against the original, to prove the tests would have caught the bugs:
        copy resources/event_processor.py next to this file, then
        EVENT_PROCESSOR_MODULE=event_processor pytest -q        # expect 3 failures

    The tests only call functions that exist in BOTH versions (load_and_aggregate_events and
    generate_summary_stats), which is what makes the second command possible.
"""
import importlib
import json
import os

import pandas as pd
import pytest

# Which implementation to test. Default is the fixed one.
ep = importlib.import_module(os.environ.get("EVENT_PROCESSOR_MODULE", "event_processor_fixed"))


def make_events(org_ids=(101, 102)):
    """Four events. Org A has two overspeeding events for one driver on one day; org B has one overspeeding
    event and one harsh-braking event (which must NOT be counted). Note 'Overspeeding' with a capital O,
    exactly as in the real data."""
    a, b = org_ids
    return [
        {"id": 1, "timestamp": "2022-01-01T10:00:00.000Z", "organisation_id": a, "driver_id": 1, "event_name": "Overspeeding", "event_duration": 10},
        {"id": 2, "timestamp": "2022-01-01T11:00:00.000Z", "organisation_id": a, "driver_id": 1, "event_name": "Overspeeding", "event_duration": 30},
        {"id": 3, "timestamp": "2022-01-02T11:00:00.000Z", "organisation_id": b, "driver_id": 2, "event_name": "Overspeeding", "event_duration": 5},
        {"id": 4, "timestamp": "2022-01-02T12:00:00.000Z", "organisation_id": b, "driver_id": 2, "event_name": "Harsh Braking", "event_duration": 99},
    ]


def write_json(tmp_path, events):
    path = tmp_path / "events.json"
    path.write_text(json.dumps(events))
    return str(path)


# Run the same test with integer ids (as in the real file) and text ids (a plausible upstream change).
# This is the regression test for the type-mismatch hypothesis (bug 3).
@pytest.mark.parametrize("org_ids", [(101, 102), ("101", "102")])
def test_overspeeding_report_is_correct_for_every_org(tmp_path, org_ids):
    """Bugs 1, 2, 3: the incident itself. Every org with overspeeding must get a correct, non-empty report.

    Original behaviour: the filter for 'overspeeding' matches nothing (bug 1) and the per-org selection
    raises KeyError because the group keys are in the index (bug 2).
    """
    out = tmp_path / "out"
    assert ep.load_and_aggregate_events(write_json(tmp_path, make_events(org_ids)), str(out)) == 2

    org_a = pd.read_csv(out / "overspeeding_report_101.csv")
    # Exact contents: driver 1 had 2 events on 2022-01-01 with durations 10 and 30 -> total 40, mean 20.
    # The columns driver_id and date must be present: bug 2 would have dropped them from the file.
    assert org_a.to_dict("records") == [
        {"driver_id": 1, "date": "2022-01-01", "event_count": 2, "total_duration": 40, "avg_duration": 20.0}
    ]

    org_b = pd.read_csv(out / "overspeeding_report_102.csv")
    assert len(org_b) == 1 and org_b.loc[0, "event_count"] == 1  # the harsh-braking event is not counted


def test_org_without_overspeeding_is_reported_not_lost(tmp_path):
    """Bugs 4, 6: an org with no overspeeding must still get a (header-only) file, and the job must not crash.
    The output directory does not exist yet, so this also covers the missing os.makedirs.
    """
    events = make_events() + [
        {"id": 9, "timestamp": "2022-01-02T12:00:00.000Z", "organisation_id": 103, "driver_id": 3, "event_name": "Harsh Braking", "event_duration": 1}
    ]
    out = tmp_path / "does" / "not" / "exist"

    ep.load_and_aggregate_events(write_json(tmp_path, events), str(out))

    report = pd.read_csv(out / "overspeeding_report_103.csv")
    assert len(report) == 0                                      # empty is correct for this org...
    assert len(pd.read_csv(out / "overspeeding_report_101.csv")) == 1  # ...and must not affect the others


def test_summary_stats_accepts_raw_events():
    """Bug 5: generate_summary_stats must work on the raw events, which have no 'date' column.

    Original behaviour: KeyError: 'date'.
    """
    stats = ep.generate_summary_stats(pd.DataFrame(make_events()))

    assert stats[101]["total_events"] == 2
    assert stats[101]["unique_drivers"] == 1
    assert stats[102]["date_range"] == "2022-01-02 to 2022-01-02"
