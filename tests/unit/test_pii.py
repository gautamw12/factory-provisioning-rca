from provisioning.pii import PiiGuard

NOTE = "rework signed off by jana.novakova@moravia-precision.example (OP-448213), +420 541 123 456"


def event_with(notes: str) -> dict:
    return {
        "device_serial": "BR1K3F00000A",
        "payload": {"model_code": "T90"},
        "metadata": {"station_id": "BRQ1-L01-ST01", "notes": notes},
    }


def test_email_operator_id_and_phone_are_masked():
    scrubbed, findings = PiiGuard("salt").scrub(event_with(NOTE))
    notes = scrubbed["metadata"]["notes"]
    assert "jana.novakova" not in notes
    assert "OP-448213" not in notes
    assert "541 123 456" not in notes
    assert {f.pii_type for f in findings} == {"email", "operator_id", "phone"}
    assert all(f.field_path == "metadata.notes" for f in findings)


def test_surrounding_text_is_kept():
    scrubbed, _ = PiiGuard("salt").scrub(event_with(NOTE))
    assert scrubbed["metadata"]["notes"].startswith("rework signed off by <email:")


def test_same_value_gets_same_token_so_events_can_still_be_correlated():
    guard = PiiGuard("salt")
    first, _ = guard.scrub(event_with("operator OP-448213 on shift"))
    second, _ = guard.scrub(event_with("handover to OP-448213"))
    token = first["metadata"]["notes"].split()[1]
    assert token.startswith("<operator_id:")
    assert token in second["metadata"]["notes"]


def test_token_depends_on_the_salt():
    a, _ = PiiGuard("salt-a").scrub(event_with("OP-448213"))
    b, _ = PiiGuard("salt-b").scrub(event_with("OP-448213"))
    assert a["metadata"]["notes"] != b["metadata"]["notes"]


def test_clean_event_is_returned_untouched():
    event = event_with("fixture recalibrated at shift start")
    scrubbed, findings = PiiGuard("salt").scrub(event)
    assert scrubbed is event
    assert findings == []


def test_input_is_not_mutated():
    event = event_with(NOTE)
    PiiGuard("salt").scrub(event)
    assert event["metadata"]["notes"] == NOTE


def test_occurrences_are_counted_per_type():
    notes = "a.b@x.example and c.d@x.example"
    _, findings = PiiGuard("salt").scrub(event_with(notes))
    assert [(f.pii_type, f.occurrences) for f in findings] == [("email", 2)]


def test_nested_metadata_is_scanned():
    event = {"metadata": {"rework": {"comment": "ask OP-100200"}, "tags": ["OP-300400"]}}
    scrubbed, findings = PiiGuard("salt").scrub(event)
    assert {f.field_path for f in findings} == {"metadata.rework.comment", "metadata.tags.0"}
    assert "OP-" not in str(scrubbed)


def test_structured_identifiers_are_not_mistaken_for_pii():
    event = {
        "metadata": {"station_id": "BRQ1-L01-ST01", "shift": "B", "notes": "serial BR1K3F00000A ok"}
    }
    _, findings = PiiGuard("salt").scrub(event)
    assert findings == []
