"""
event_processor_fixed.py - corrected version of resources/event_processor.py  (Part 1, Q1b)

WHAT THE SCRIPT DOES
    Reads events.json, counts overspeeding events per organisation / driver / day, and
    writes one CSV per organisation: <out_dir>/overspeeding_report_<org_id>.csv

THE INCIDENT
    Analytics reported "some organisations show zero overspeeding events since Thursday".

BUGS FOUND  (each one is marked "BUG n" next to the code that fixes it)

    n | Bug in the original                                  | Symptom
    --+------------------------------------------------------+-------------------------------------------
    1 | Filter compares to 'overspeeding'; data has          | Filter matches 0 rows, so every report is
      | 'Overspeeding' (capital O).                          | empty. This alone explains "zero events".
    2 | groupby() moves organisation_id/driver_id/date into  | Original line 42 raises KeyError. Even if it
      | the index, then the code reads them as columns and   | did not, to_csv(index=False) would drop
      | writes with index=False.                             | driver_id and date from the file.
    3 | organisation_id type is never controlled (int in     | A comparison like `col == "101"` against an
      | the JSON, text in file names / any caller).          | int column silently matches nothing. This is
      |                                                      | a HYPOTHESIS for the "240 filtered, 0 written"
      |                                                      | production logs; see ANSWERS.md, 1a.
    4 | Org list comes from ALL events but the data comes    | An org with no overspeeding gets an empty
      | from overspeeding only; an empty result is silent.   | file and no signal. Looks like success.
    5 | generate_summary_stats() reads events_df['date'],    | KeyError: 'date' for any caller that passes
      | a column only created inside the other function.     | the raw events.
    6 | No os.makedirs(), no column check, hard-coded paths. | Fails on a clean machine; schema drift gives
      |                                                      | confusing errors.

DESIGN NOTE (not a bug): the report date is the UTC calendar date taken from the timestamp.
    Events carry no timezone, so a "local day" report is impossible from this file alone.
    Trips do have a timezone; events do not. That needs a decision from the business.

HOW TO RUN
    python event_processor_fixed.py path/to/events.json output_dir/
"""
import json
import logging
import os

import pandas as pd

log = logging.getLogger("event_processor")

# Columns every event must have. Checked once, up front (BUG 6), so a bad file fails with a clear message
# instead of a KeyError deep inside pandas.
REQUIRED_COLUMNS = {"id", "timestamp", "organisation_id", "driver_id", "event_name", "event_duration"}

# Column order of the aggregate table, also used to build an empty frame with the right shape.
AGG_COLUMNS = ["organisation_id", "driver_id", "date", "event_count", "total_duration", "avg_duration"]


def load_events(src_file: str) -> pd.DataFrame:
    """Read events.json into a DataFrame and add the helper columns the rest of the script relies on."""
    with open(src_file) as f:
        events = json.load(f)
    df = pd.DataFrame(events)

    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:  # BUG 6: fail early, and say what is wrong
        raise ValueError(f"{src_file} is missing required columns: {sorted(missing)}")

    # BUG 3: make organisation_id ONE type (text) for the whole script. File names use text anyway, and
    # this stops int-vs-str comparisons from silently matching nothing.
    df["organisation_id"] = df["organisation_id"].astype(str)

    # BUG 1: normalise the event name. Real data says "Overspeeding"; the original compared to
    # "overspeeding". Lower-casing and trimming makes the match independent of casing and stray spaces.
    df["event_name_norm"] = df["event_name"].astype(str).str.strip().str.lower()

    # UTC calendar date. to_datetime() validates the timestamp, whereas the original's x[:10] string slice
    # would happily accept garbage. (See DESIGN NOTE above about local time.)
    df["date"] = pd.to_datetime(df["timestamp"], utc=True).dt.strftime("%Y-%m-%d")
    return df


def aggregate_overspeeding(df: pd.DataFrame) -> pd.DataFrame:
    """Count overspeeding events per organisation / driver / day. Returns a flat table (no index)."""
    overspeeding = df[df["event_name_norm"] == "overspeeding"]  # BUG 1 (the fix is in load_events)

    if overspeeding.empty:
        # groupby on an empty frame can behave oddly across pandas versions, so return an explicit empty table.
        return pd.DataFrame(columns=AGG_COLUMNS)

    # BUG 2: as_index=False keeps organisation_id, driver_id and date as normal COLUMNS.
    # In the original they became the index, which is why `agg['organisation_id']` raised KeyError.
    return overspeeding.groupby(["organisation_id", "driver_id", "date"], as_index=False).agg(
        event_count=("id", "count"),
        total_duration=("event_duration", "sum"),
        avg_duration=("event_duration", "mean"),
    )


def load_and_aggregate_events(src_file: str, out_dir: str) -> int:
    """Run the whole job. Returns the number of organisations written (same contract as the original)."""
    df = load_events(src_file)
    agg = aggregate_overspeeding(df)
    log.info("Loaded %d events; %d overspeeding; %d aggregate rows",
             len(df), int((df["event_name_norm"] == "overspeeding").sum()), len(agg))

    os.makedirs(out_dir, exist_ok=True)  # BUG 6: the original crashed if out_dir did not exist

    # Every organisation in the input gets a file, even if it has no overspeeding. Downstream readers can then
    # rely on the file existing. (An org with no file would look the same as "the job did not run".)
    orgs = sorted(df["organisation_id"].unique())
    for org_id in orgs:
        # Filter the AGGREGATED table (original line 42 did this on an index-keyed frame and crashed).
        org_data = agg[agg["organisation_id"] == org_id].drop(columns="organisation_id")
        filepath = os.path.join(out_dir, f"overspeeding_report_{org_id}.csv")
        org_data.to_csv(filepath, index=False)  # safe now: the keys are columns, not index (BUG 2)

        # BUG 4: an empty report can be legitimate, but it must never be silent. A WARNING is greppable and
        # can be alerted on; the original logged the same INFO line for 0 rows and 200 rows.
        level = logging.WARNING if org_data.empty else logging.INFO
        log.log(level, "Wrote %d rows to %s", len(org_data), filepath)
    return len(orgs)


def generate_summary_stats(events_df: pd.DataFrame) -> dict:
    """Per-organisation summary over ALL events. Accepts the raw events frame."""
    df = events_df
    if "date" not in df.columns:
        # BUG 5: the original assumed a 'date' column that only existed inside another function.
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
    # The original hard-coded 'events.json' and 'output/' (BUG 6). Arguments keep those as defaults.
    src = sys.argv[1] if len(sys.argv) > 1 else "events.json"
    out = sys.argv[2] if len(sys.argv) > 2 else "output/"
    load_and_aggregate_events(src, out)
