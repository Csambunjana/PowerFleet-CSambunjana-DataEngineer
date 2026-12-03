"""
test_validator.py - tests for validator.py  (Part 1, Q2b)

Run:  cd q2_data_validation && pytest -q

Every test uses a fixed "now" (2022-01-06) so results do not depend on the day the tests run.
The records are built by good_record(), which returns a valid event, then breaks one thing at a time.
"""
import json
from datetime import datetime, timezone

import pytest

import validator as v

NOW = datetime(2022, 1, 6, tzinfo=timezone.utc)


def good_record(**overrides):
    """A valid event. Tests override one field to break exactly one rule."""
    record = {"id": 1, "timestamp": "2022-01-05T10:00:00.000Z", "organisation_id": 101,
              "driver_id": 1001, "event_name": "Overspeeding", "event_duration": 30}
    record.update(overrides)
    return record


def rules_seen(report):
    """Set of rule names that fired anywhere in the report."""
    from_rejected = {i.rule for _, _, issues in report.rejected for i in issues}
    from_others = {i.rule for _, issues in report.flagged + report.autofixed for i in issues}
    return from_rejected | from_others


# ---------------------------------------------------------------------------------------------- REJECT
@pytest.mark.parametrize("bad_record, expected_rule", [
    (good_record(event_duration=0), "non_positive_duration"),
    (good_record(event_duration=-5), "non_positive_duration"),
    (good_record(event_duration=float("nan")), "non_positive_duration"),   # NaN is not > 0
    (good_record(timestamp="yesterday"), "bad_timestamp"),
    (good_record(timestamp="2022-02-01T00:00:00Z"), "future_timestamp"),
    (good_record(driver_id=None), "missing_field"),
    (good_record(driver_id="abc"), "bad_type"),
    (good_record(id=True), "bad_type"),                                     # bool must not pass as an integer
])
def test_record_is_rejected_for_the_right_reason(bad_record, expected_rule):
    report = v.validate([bad_record], NOW)
    assert len(report.rejected) == 1 and not report.accepted
    assert expected_rule in rules_seen(report)


def test_second_record_with_same_id_is_rejected_first_is_kept():
    report = v.validate([good_record(), good_record()], NOW)
    assert len(report.accepted) == 1
    assert "duplicate_id" in rules_seen(report)


def test_garbage_records_do_not_crash_the_validator():
    report = v.validate([None, 5, "text", {}], NOW)
    assert len(report.rejected) == 4


# --------------------------------------------------------------------------------------------- AUTOFIX
def test_autofix_repairs_value_and_keeps_record():
    report = v.validate([good_record(event_name=" overspeeding ", driver_id="1001")], NOW)
    assert report.accepted[0]["event_name"] == "Overspeeding"
    assert report.accepted[0]["driver_id"] == 1001
    assert len(report.autofixed) == 1


def test_autofix_does_not_modify_the_callers_data():
    original = good_record(driver_id="1001")
    v.validate([original], NOW)
    assert original["driver_id"] == "1001"          # we worked on a copy


# ------------------------------------------------------------------------------------------------ FLAG
def test_flagged_records_are_kept():
    report = v.validate([good_record(event_name="Tailgating"), good_record(id=2, event_duration=99999)], NOW)
    assert len(report.accepted) == 2 and len(report.flagged) == 2
    assert {"unknown_event_name", "implausible_duration"} <= rules_seen(report)


def test_old_record_is_flagged_not_rejected():
    report = v.validate([good_record(timestamp="2021-01-01T00:00:00Z")], NOW)
    assert len(report.accepted) == 1 and "stale_timestamp" in rules_seen(report)


# ------------------------------------------------------------------------------------ REPORT AND COUNTS
def test_counts_are_consistent_when_a_record_is_both_fixed_and_flagged():
    """Regression: the first version double-subtracted a record that was autofixed AND flagged."""
    both = good_record(id=2, driver_id="1002", event_name="Tailgating")   # autofix (id text) + flag (unknown name)
    report = v.validate([good_record(), both, good_record(id=3, event_duration=0)], NOW)
    s = report.summary()
    assert s["total_records"] == 3
    assert s["accepted"] == 2 and s["rejected"] == 1
    assert s["accepted_clean"] == 1                       # only the first record has no issue at all
    assert s["accepted_with_autofix"] == 1 and s["accepted_with_flags"] == 1   # same record counted in both


def test_driver_in_two_organisations_is_a_dataset_level_finding():
    report = v.validate([good_record(), good_record(id=2, organisation_id=102)], NOW)
    assert len(report.accepted) == 2                       # not rejected, only reported
    assert any("more than one organisation" in d for d in report.dataset_issues)


def test_text_report_names_the_reason_for_a_rejection():
    text = v.validate([good_record(event_duration=0)], NOW).render_text()
    assert "FAILED" in text and "event_duration=0" in text


# ------------------------------------------------------------------------------------------ FILE LEVEL
@pytest.mark.parametrize("content, expected_message", [
    (None, "not found"),                 # file does not exist
    ("", "empty"),
    ("   \n", "empty"),
    ("{not json", "invalid JSON"),
    ('{"a": 1}', "array"),               # valid JSON but not a list of events
    ("[]", "no events"),
])
def test_unusable_files_give_a_clear_error(tmp_path, content, expected_message):
    path = tmp_path / "events.json"
    if content is not None:
        path.write_text(content)
    with pytest.raises(v.FileLevelError, match=expected_message):
        v.load_records(str(path))


# ------------------------------------------------------------------------------------------------- CLI
def test_exit_codes_distinguish_file_problem_from_bad_records(tmp_path):
    bad_rows = tmp_path / "bad.json"
    bad_rows.write_text(json.dumps([good_record(event_duration=0)]))
    good = tmp_path / "good.json"
    good.write_text(json.dumps([good_record()]))

    assert v.main([str(tmp_path / "missing.json")]) == 1          # the file itself is unusable
    assert v.main([str(bad_rows), "--as-of", "2022-01-06"]) == 2  # some records rejected
    assert v.main([str(good), "--as-of", "2022-01-06"]) == 0      # all fine


def test_as_of_makes_an_old_file_validate_without_stale_flags(tmp_path):
    path = tmp_path / "old.json"
    path.write_text(json.dumps([good_record()]))
    out = tmp_path / "report.json"
    v.main([str(path), "--as-of", "2022-01-06", "--out", str(out)])
    assert json.loads(out.read_text())["accepted_clean"] == 1       # without --as-of this would be flagged stale
