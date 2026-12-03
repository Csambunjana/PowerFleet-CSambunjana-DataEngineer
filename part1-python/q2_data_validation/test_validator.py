import json
from datetime import datetime, timezone

import pytest

import validator as v

NOW = datetime(2022, 1, 6, tzinfo=timezone.utc)


def rec(**kw):
    base = {"id": 1, "timestamp": "2022-01-05T10:00:00.000Z", "organisation_id": 101, "driver_id": 1001,
            "event_name": "Overspeeding", "event_duration": 30}
    base.update(kw)
    return base


def rules_hit(report):
    return {i.rule for _, _, iss in report.rejected for i in iss} | \
           {i.rule for _, iss in report.flagged + report.autofixed for i in iss}


def test_clean_record_passes():
    r = v.validate([rec()], NOW)
    assert len(r.clean) == 1 and not r.rejected and not r.flagged and not r.autofixed


@pytest.mark.parametrize("bad,rule", [
    (rec(event_duration=0), "non_positive_duration"),
    (rec(event_duration=-5), "non_positive_duration"),
    (rec(timestamp="yesterday"), "bad_timestamp"),
    (rec(timestamp="2022-02-01T00:00:00Z"), "future_timestamp"),
    (rec(driver_id=None), "missing_field"),
    (rec(driver_id="abc"), "bad_type"),
])
def test_rejects(bad, rule):
    r = v.validate([bad], NOW)
    assert len(r.rejected) == 1 and rule in rules_hit(r) and not r.clean


def test_duplicate_id_rejects_second_occurrence_only():
    r = v.validate([rec(), rec()], NOW)
    assert len(r.clean) == 1 and "duplicate_id" in rules_hit(r)


def test_autofix_normalises_and_keeps_record():
    r = v.validate([rec(event_name=" overspeeding ", driver_id="1001")], NOW)
    assert r.clean[0]["event_name"] == "Overspeeding" and r.clean[0]["driver_id"] == 1001
    assert len(r.autofixed) == 1


def test_flags_keep_record():
    r = v.validate([rec(event_name="Tailgating"), rec(id=2, event_duration=99999)], NOW)
    assert len(r.clean) == 2 and len(r.flagged) == 2


def test_non_object_and_empty_records_do_not_crash():
    r = v.validate([None, 5, "x", {}], NOW)
    assert len(r.rejected) == 4


def test_driver_in_multiple_orgs_is_dataset_issue():
    r = v.validate([rec(), rec(id=2, organisation_id=102)], NOW)
    assert any("more than one organisation" in d for d in r.dataset_issues)


@pytest.mark.parametrize("content,needle", [
    (None, "not found"), ("", "empty"), ("   \n", "empty"), ("{not json", "invalid JSON"),
    ('{"a": 1}', "array"), ("[]", "no events"),
])
def test_file_level_failures(tmp_path, content, needle):
    p = tmp_path / "e.json"
    if content is not None:
        p.write_text(content)
    with pytest.raises(v.FileLevelError, match=needle):
        v.load_records(str(p))


def test_cli_exit_codes(tmp_path):
    good, bad = tmp_path / "g.json", tmp_path / "b.json"
    good.write_text(json.dumps([rec(timestamp="2022-01-05T10:00:00Z")]))
    bad.write_text(json.dumps([rec(event_duration=0)]))
    assert v.main([str(tmp_path / "nope.json")]) == 1
    assert v.main([str(bad)]) == 2
