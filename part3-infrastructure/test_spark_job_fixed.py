"""Checks compute_risk_scores() against a plain-Python copy of the ORIGINAL per-driver logic.
Run from the repo root:  .venv/bin/python -m pytest part3-infrastructure -q
Needs Java and pyspark."""
import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

import spark_job_fixed as job  # noqa: E402

WEIGHTS = {"Overspeeding": 3.0, "Harsh Braking": 2.0, "Harsh Cornering": 1.0, "Harsh Acceleration": 1.0}

TRIPS = [  # driver_id, trip_distance
    (1, 100.0), (1, 50.0), (2, 200.0), (3, 0.0), (4, 10.0), (None, 99.0),
]
EVENTS = [  # driver_id, event_name
    (1, "Overspeeding"), (1, "Harsh Braking"), (1, "Harsh Braking"), (2, "Harsh Cornering"),
    (3, "Overspeeding"),            # driver with zero distance: original gives 0 per-1000km
    (5, "Overspeeding"),            # driver with events but NO trips: not "active", must be absent
    (2, "Tailgating"),              # unknown event name: weight 0
    (None, "Overspeeding"),         # null driver: dropped
]


def original_logic(trips, events):
    """Same arithmetic as resources/spark_job.py, one driver at a time, in plain Python."""
    out = {}
    for d in {d for d, _ in trips if d is not None}:
        dist = sum(x for dd, x in trips if dd == d)
        count = sum(1 for dd, _ in trips if dd == d)
        score = sum(WEIGHTS.get(n, 0) for dd, n in events if dd == d)
        per_1000 = score / dist * 1000 if dist > 0 else 0
        out[d] = (score, per_1000, count, dist)
    return out


@pytest.fixture(scope="module")
def spark():
    s = SparkSession.builder.master("local[1]").appName("test").config("spark.ui.enabled", "false") \
        .config("spark.sql.shuffle.partitions", "2").getOrCreate()
    yield s
    s.stop()


def test_matches_original_logic(spark):
    trips = spark.createDataFrame(TRIPS, "driver_id long, trip_distance double")
    events = spark.createDataFrame(EVENTS, "driver_id long, event_name string")
    got = {r.driver_id: (r.risk_score, r.risk_score_per_1000km, r.trip_count, r.total_distance)
           for r in job.compute_risk_scores(trips, events).collect()}
    expected = original_logic(TRIPS, EVENTS)

    assert got.keys() == expected.keys() == {1, 2, 3, 4}
    for d in expected:
        assert got[d] == pytest.approx(expected[d]), f"driver {d}"
    assert got[3][1] == 0.0          # zero distance -> 0, not divide-by-zero
    assert 5 not in got              # events without trips are not scored (original behaviour)


def test_window_bounds_has_upper_bound():
    assert job.window_bounds("2025-03-31") == ("2025-03-01", "2025-03-31")
