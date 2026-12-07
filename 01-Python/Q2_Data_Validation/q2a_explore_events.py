"""
q2a_explore_events.py - reproducible data profiling for Part 1, Q2a.

PURPOSE
    Q2a asks for at least 4 data-quality issues "you observe (or would expect in production)".
    This script prints the OBSERVED ones, so every claim in README.md can be re-checked:

        python q2a_explore_events.py path/to/events.json [path/to/trips.json]

    Issues that are only EXPECTED in production (malformed records, missing fields, duplicates from
    device retries) cannot appear in this clean sample. They are tested with synthetic records in
    test_validator.py instead.

HOW TO READ THE OUTPUT
    Each section prints a number and a one-line "so what". Section numbers match README.md, Q2a.
"""
from __future__ import annotations  # lets `str | None` in a type hint load on Python 3.9

import json
import sys

import pandas as pd


def section(title: str) -> None:
    print(f"\n=== {title}")


def main(events_path: str, trips_path: str | None) -> None:
    events = pd.DataFrame(json.load(open(events_path)))
    events["ts"] = pd.to_datetime(events["timestamp"], utc=True)

    # ------------------------------------------------------------------ baseline: what IS clean
    section("0. Baseline: what looks fine")
    print("rows:", len(events))
    print("nulls per column:", events.drop(columns="ts").isna().sum().to_dict())
    print("duplicate ids:", int(events["id"].duplicated().sum()))
    print("duplicate rows ignoring id:", int(events.drop(columns=["id", "ts"]).duplicated().sum()))
    print("event_name values:", events["event_name"].value_counts().to_dict())
    print("event_duration min/max:", events["event_duration"].min(), events["event_duration"].max())
    print("timestamp formats (string lengths):", events["timestamp"].str.len().value_counts().to_dict())

    # ------------------------------------------------------------------ issue 1
    section("1. driver_id is not unique to one organisation")
    per_pair = events.groupby(["driver_id", "organisation_id"]).size().unstack(fill_value=0)
    print(per_pair.to_string())
    print("So what: the brief says a driver is employed by ONE organisation. Any join or risk score keyed on")
    print("driver_id alone would mix two customers' data.")

    # ------------------------------------------------------------------ issue 2
    section("2. Same driver in two organisations at the same time (physically implausible)")
    # An event occupies [timestamp, timestamp + duration seconds]. A real driver cannot be driving for two
    # different customers at once, so overlapping intervals across organisations point to non-unique ids
    # (or bad data) rather than a real person.
    events["end"] = events["ts"] + pd.to_timedelta(events["event_duration"], unit="s")
    clashes = 0
    for _, group in events.sort_values("ts").groupby("driver_id"):
        rows = group.to_dict("records")
        for i, a in enumerate(rows):
            for b in rows[i + 1:]:
                if b["ts"] > a["end"]:
                    break  # sorted by start time: nothing later can overlap `a`
                if a["organisation_id"] != b["organisation_id"]:
                    clashes += 1
    print("overlapping event pairs for one driver across two organisations:", clashes)
    print("So what: supports issue 1. If this is > 0, driver_id is probably only unique within an org.")

    # ------------------------------------------------------------------ issue 3
    section("3. Data is old (stale)")
    print("first event:", events["ts"].min(), "| last event:", events["ts"].max())
    print("age of newest event in days:", (pd.Timestamp.now(tz="UTC") - events["ts"].max()).days)
    print("So what: any 'last 30 days' logic (see Q3) returns nothing on this file. A validator must also decide")
    print("whether 'old' is an error. Production logs in the brief are from 2026, so this file is a stale sample.")

    # ------------------------------------------------------------------ issue 4
    section("4. No timezone, no device id, no ingestion time on events")
    print("columns:", [c for c in events.columns if c not in ('ts', 'end')])
    print("So what: events cannot be localised (trips can), traced to a device, or checked for arrival delay.")
    print("The 30-second alerting target in Part 4 cannot be measured from this file.")

    # ------------------------------------------------------------------ issue 5
    section("5. Rows are not in time order")
    out_of_order = int((events["ts"].diff().dt.total_seconds() < 0).sum())
    print("rows whose timestamp is earlier than the previous row's:", out_of_order, "of", len(events) - 1)
    print("So what: code that assumes the file is sorted (windows, 'latest event') will be wrong. Sort explicitly.")

    # ------------------------------------------------------------------ issue 6
    if trips_path:
        section("6. Events and trips disagree about who exists")
        trips = pd.DataFrame(json.load(open(trips_path)))
        # .tolist() turns numpy integers into plain Python ints, so the printout is readable.
        ev_pairs = set(map(tuple, events[["organisation_id", "driver_id"]].drop_duplicates().values.tolist()))
        tr_pairs = set(map(tuple, trips[["organisation_id", "driver_id"]].drop_duplicates().values.tolist()))
        print("(org, driver) pairs only in trips:", sorted(tr_pairs - ev_pairs))
        print("(org, driver) pairs only in events:", sorted(ev_pairs - tr_pairs))
        print("organisations in events:", sorted(events["organisation_id"].unique().tolist()),
              "| in trips:", sorted(trips["organisation_id"].unique().tolist()))
        print("So what: an inner join silently drops drivers with trips but no events (they look perfectly safe,")
        print("or invisible). Needs an explicit decision.")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
