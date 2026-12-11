import json

from transitstream.alerts.consumer import collapse, parse_alert

DETOUR = '<div data-effect="DETOUR"></div><p><b>Title here</b></p><p>Body</p>'


def message(entity_id="1", fetched_at=100.0, text=DETOUR, routes=("5",), stop=None):
    informed = [{"agencyId": "Calgary Transit", "routeId": r} for r in routes]
    if stop:
        informed.append({"agencyId": "Calgary Transit", "stopId": stop})
    return json.dumps(
        {
            "feed": "alerts",
            "fetched_at": fetched_at,
            "feed_timestamp": 90,
            "entity_id": entity_id,
            "entity": {
                "id": entity_id,
                "alert": {
                    "activePeriod": [{"start": "1000", "end": "2000"}],
                    "informedEntity": informed,
                    "headerText": {"translation": [{"text": "", "language": "en"}]},
                    "descriptionText": {
                        "translation": [{"text": text, "language": "en"}]
                    },
                },
            },
        }
    ).encode()


def test_alert_is_parsed_into_effect_title_routes_stops_and_period():
    alert = parse_alert(message(stop="5941", routes=("5", "6")))
    assert alert["entity_id"] == "1" and alert["effect"] == "DETOUR"
    assert alert["title"] == "Title here" and alert["description"] == "Title here Body"
    assert alert["routes"] == ["5", "6"] and alert["stops"] == ["5941"]
    assert (alert["start"], alert["end"]) == (1000.0, 2000.0)


def test_content_hash_ignores_fetch_time_but_not_content():
    first = parse_alert(message(fetched_at=100.0))
    later = parse_alert(message(fetched_at=130.0))
    edited = parse_alert(message(text=DETOUR.replace("Body", "New body")))
    assert first["content_hash"] == later["content_hash"]
    assert first["content_hash"] != edited["content_hash"]


def test_malformed_messages_are_ignored():
    assert parse_alert(b"not json") is None
    assert parse_alert(json.dumps({"entity_id": "1", "fetched_at": 1}).encode()) is None


def test_repeats_of_one_alert_collapse_to_a_row_with_first_and_last_seen():
    rows = collapse([parse_alert(message(fetched_at=t)) for t in (130.0, 100.0, 160.0)])
    assert len(rows) == 1
    assert (rows[0][2], rows[0][3]) == (100.0, 160.0)  # first_seen, last_seen
