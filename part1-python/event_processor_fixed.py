"""
event_processor_fixed.py - corrected nightly overspeeding aggregation.

Fixes vs. the original (see ANSWERS.md, Q1b):
  1. event_name compared case-insensitively (data uses "Overspeeding", code used "overspeeding").
  2. groupby(..., as_index=False) so organisation_id/driver_id/date stay columns.
  3. Output filtered per organisation on the *aggregated* frame, with a consistent id dtype.
  4. Header-only CSV for orgs with no overspeeding; driver_id/date no longer lost on write.
  5. Output directory is created; required columns are checked; progress is logged.
  6. generate_summary_stats no longer depends on a 'date' column that only existed inside another function.
"""
import json
import logging
import os

import pandas as pd

log = logging.getLogger("event_processor")

REQUIRED_COLUMNS = {"id", "timestamp", "organisation_id", "driver_id", "event_name", "event_duration"}
AGG_COLUMNS = ["organisation_id", "driver_id", "date", "event_count", "total_duration", "avg_duration"]


def load_events(src_file: str) -> pd.DataFrame:
    with open(src_file) as f:
        events = json.load(f)
    df = pd.DataFrame(events)
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"{src_file} is missing required columns: {sorted(missing)}")
    # Normalise once so every later comparison/groupby sees consistent values.
    df["organisation_id"] = df["organisation_id"].astype(str)
    df["event_name_norm"] = df["event_name"].astype(str).str.strip().str.lower()
    # UTC calendar date. (Events carry no timezone, so localisation is not possible here.)
    df["date"] = pd.to_datetime(df["timestamp"], utc=True).dt.strftime("%Y-%m-%d")
    return df


def aggregate_overspeeding(df: pd.DataFrame) -> pd.DataFrame:
    overspeeding = df[df["event_name_norm"] == "overspeeding"]
    if overspeeding.empty:
        return pd.DataFrame(columns=AGG_COLUMNS)
    return overspeeding.groupby(["organisation_id", "driver_id", "date"], as_index=False).agg(
        event_count=("id", "count"),
        total_duration=("event_duration", "sum"),
        avg_duration=("event_duration", "mean"),
    )


def load_and_aggregate_events(src_file: str, out_dir: str) -> int:
    df = load_events(src_file)
    agg = aggregate_overspeeding(df)
    log.info("Loaded %d events, %d overspeeding, %d aggregate rows",
             len(df), (df["event_name_norm"] == "overspeeding").sum(), len(agg))

    os.makedirs(out_dir, exist_ok=True)
    orgs = sorted(df["organisation_id"].unique())
    for org_id in orgs:
        org_data = agg[agg["organisation_id"] == org_id].drop(columns="organisation_id")
        filepath = os.path.join(out_dir, f"overspeeding_report_{org_id}.csv")
        org_data.to_csv(filepath, index=False)
        # An empty org can be legitimate, but it should never be silent.
        level = logging.WARNING if org_data.empty else logging.INFO
        log.log(level, "Wrote %d rows to %s", len(org_data), filepath)
    return len(orgs)


def generate_summary_stats(events_df: pd.DataFrame) -> dict:
    df = events_df
    if "date" not in df.columns:
        df = df.assign(date=pd.to_datetime(df["timestamp"], utc=True).dt.strftime("%Y-%m-%d"))
    summary = {}
    for org_id, org_events in df.groupby("organisation_id"):
        summary[org_id] = {
            "total_events": len(org_events),
            "unique_drivers": org_events["driver_id"].nunique(),
            "avg_duration": org_events["event_duration"].mean(),
            "date_range": f"{org_events['date'].min()} to {org_events['date'].max()}",
        }
    return summary


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    src = sys.argv[1] if len(sys.argv) > 1 else "events.json"
    out = sys.argv[2] if len(sys.argv) > 2 else "output/"
    load_and_aggregate_events(src, out)
