"""Run from part1-python/:  pytest -q
Set EVENTS_JSON=/path/to/events.json to also run the real-data test."""
import json
import os

import pandas as pd
import pytest

import event_processor_fixed as ep

EVENTS = [
    {"id": 1, "timestamp": "2022-01-01T10:00:00.000Z", "organisation_id": 101, "driver_id": 1, "event_name": "Overspeeding", "event_duration": 10},
    {"id": 2, "timestamp": "2022-01-01T11:00:00.000Z", "organisation_id": 101, "driver_id": 1, "event_name": "Overspeeding", "event_duration": 30},
    {"id": 3, "timestamp": "2022-01-02T11:00:00.000Z", "organisation_id": 102, "driver_id": 2, "event_name": "Overspeeding", "event_duration": 5},
    {"id": 4, "timestamp": "2022-01-02T12:00:00.000Z", "organisation_id": 102, "driver_id": 2, "event_name": "Harsh Braking", "event_duration": 99},
]


@pytest.fixture
def src(tmp_path):
    p = tmp_path / "events.json"
    p.write_text(json.dumps(EVENTS))
    return str(p)


def test_overspeeding_is_matched_case_insensitively(src):
    """Catches bug 1: 'Overspeeding' in data vs 'overspeeding' in code -> zero rows."""
    agg = ep.aggregate_overspeeding(ep.load_events(src))
    assert agg["event_count"].sum() == 3


def test_every_org_file_has_rows_and_keeps_driver_and_date(src, tmp_path):
    """Catches bugs 2/3: groupby keys in index -> KeyError / dropped columns / empty org files."""
    out = tmp_path / "out"
    assert ep.load_and_aggregate_events(src, str(out)) == 2
    a = pd.read_csv(out / "overspeeding_report_101.csv")
    assert list(a.columns) == ["driver_id", "date", "event_count", "total_duration", "avg_duration"]
    assert a.iloc[0].to_dict() == {"driver_id": 1, "date": "2022-01-01", "event_count": 2, "total_duration": 40, "avg_duration": 20.0}
    assert len(pd.read_csv(out / "overspeeding_report_102.csv")) == 1


def test_org_without_overspeeding_gets_header_only_file_and_no_crash(tmp_path):
    events = [e for e in EVENTS if e["organisation_id"] == 101] + [
        {"id": 9, "timestamp": "2022-01-02T12:00:00.000Z", "organisation_id": 103, "driver_id": 3, "event_name": "Harsh Braking", "event_duration": 1}]
    p = tmp_path / "e.json"
    p.write_text(json.dumps(events))
    ep.load_and_aggregate_events(str(p), str(tmp_path / "o"))
    assert len(pd.read_csv(tmp_path / "o" / "overspeeding_report_103.csv")) == 0


def test_summary_stats_works_on_raw_frame():
    """Catches bug 6: function used df['date'] which only existed inside the other function."""
    s = ep.generate_summary_stats(pd.DataFrame(EVENTS))
    assert s[101]["total_events"] == 2 and s[102]["date_range"] == "2022-01-02 to 2022-01-02"


@pytest.mark.skipif(not os.environ.get("EVENTS_JSON"), reason="set EVENTS_JSON to the real events.json")
def test_real_data_total_matches_raw_count():
    df = ep.load_events(os.environ["EVENTS_JSON"])
    agg = ep.aggregate_overspeeding(df)
    assert agg["event_count"].sum() == (df["event_name"] == "Overspeeding").sum() == 240
