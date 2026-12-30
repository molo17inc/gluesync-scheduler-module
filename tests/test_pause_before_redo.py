# -*- coding: utf-8 -*-
"""Unit tests for pause-then-poll-settled (Hold, Error, or Warning) before redo."""

import os
from unittest.mock import patch

import pytest


def _time_then_expire(*initial, expired=10.0):
    """time.time is also used by logging; never exhaust the mock."""
    seq = list(initial)

    def _now():
        return seq.pop(0) if seq else expired

    return _now


from gluesync_scheduler.core import play_pause
from gluesync_scheduler.core.play_pause import CoreHubClient, recent_core_hub_error, recent_core_hub_failure
from gluesync_scheduler.models.redo import redo_pause_timeout_seconds, redo_poll_seconds


HOLD = {"entityId": "e1", "isSyncActive": False, "isMigrationActive": False, "errorState": None}
ACTIVE = {"entityId": "e1", "isSyncActive": True, "isMigrationActive": False, "errorState": None}


@pytest.fixture
def client(monkeypatch):
    CoreHubClient._instance = None
    CoreHubClient._discovered_url = "http://localhost:1717"
    monkeypatch.setenv("CHRONOS_REDO_PAUSE_TIMEOUT", "2")
    monkeypatch.setenv("CHRONOS_REDO_POLL_INTERVAL", "0.001")
    monkeypatch.setattr(play_pause, "_recent_hub_errors", {})
    instance = CoreHubClient()
    yield instance
    CoreHubClient._instance = None


def test_is_entity_settled_true_when_idle(client):
    assert client._is_entity_settled(HOLD) is True


def test_is_entity_settled_false_when_sync_active(client):
    assert client._is_entity_settled(ACTIVE) is False


def test_is_entity_settled_false_when_migration_active(client):
    entry = {"entityId": "e1", "isSyncActive": False, "isMigrationActive": True, "errorState": None}
    assert client._is_entity_settled(entry) is False


def test_is_entity_settled_true_when_error_state_set(client):
    # 184b6bd: Error is a settled state — only Active keeps the poller waiting.
    entry = {"entityId": "e1", "isSyncActive": False, "isMigrationActive": False, "errorState": "FAILED"}
    assert client._is_entity_settled(entry) is True


def test_is_entity_settled_true_when_error_state_empty_object(client):
    # Empty {} is a cleared error (Hold), still settled.
    entry = {"entityId": "e1", "isSyncActive": False, "isMigrationActive": False, "errorState": {}}
    assert client._is_entity_settled(entry) is True


def test_is_entity_settled_true_when_warning_severity(client):
    entry = {
        "entityId": "e1",
        "isSyncActive": False,
        "isMigrationActive": False,
        "errorState": {"severity": "WARNING", "code": "LAG"},
    }
    assert client._is_entity_settled(entry) is True
    assert client._entity_has_warning(entry) is True


def test_is_entity_settled_true_when_warning_even_if_sync_flag(client):
    # Hub !2219: entity can keep running while Warning.
    entry = {
        "entityId": "e1",
        "isSyncActive": True,
        "isMigrationActive": False,
        "errorState": {"severity": "WARNING"},
    }
    assert client._is_entity_settled(entry) is True


def test_is_entity_settled_true_when_error_even_if_sync_flag(client):
    entry = {
        "entityId": "e1",
        "isSyncActive": True,
        "isMigrationActive": False,
        "errorState": {"severity": "ERROR"},
    }
    assert client._is_entity_settled(entry) is True


def test_entity_has_warning_reads_errorstate_severity(client):
    assert client._entity_has_warning({"errorState": {}}) is False
    assert client._entity_has_warning({"errorState": None}) is False
    assert client._entity_has_warning({"errorState": {"code": "X"}}) is False
    assert client._entity_has_warning({"errorState": {"severity": "ERROR"}}) is False
    assert client._entity_has_warning({"errorState": {"severity": "WARNING"}}) is True
    assert client._entity_has_warning({"errorState": {"severity": "warning"}}) is True


def test_entity_has_error_empty_object_is_not_error(client):
    assert client._entity_has_error({"errorState": {}}) is False
    assert client._entity_has_error({"errorState": None}) is False
    assert client._entity_has_error({"errorState": {"code": "X"}}) is True
    assert client._entity_has_error({"errorState": "FAILED"}) is True


def test_is_entity_settled_false_for_non_dict(client):
    assert client._is_entity_settled(None) is False
    assert client._is_entity_settled("hold") is False


@pytest.mark.parametrize(
    "entry,expected",
    [
        ({"entityId": "a"}, "a"),
        ({"entityID": "b"}, "b"),
        ({"id": "c"}, "c"),
        ({"entity_id": "d"}, "d"),
        ({}, None),
    ],
)
def test_entity_status_id(client, entry, expected):
    assert client._entity_status_id(entry) == expected


def test_wait_for_entities_settled_empty_ids(client):
    assert client._wait_for_entities_settled("p1", []) is True


def test_wait_for_entities_settled_already_hold(client):
    with patch.object(client, "read_entity_statuses", return_value=[HOLD]):
        assert client._wait_for_entities_settled("p1", ["e1"], timeout=1, poll_interval=0) is True


def test_wait_for_entities_settled_polls_then_hold(client):
    with patch.object(
        client,
        "read_entity_statuses",
        side_effect=[[ACTIVE], [HOLD]],
    ), patch("gluesync_scheduler.core.play_pause.time.sleep"):
        assert client._wait_for_entities_settled("p1", ["e1"], timeout=5, poll_interval=0) is True


def test_wait_for_entities_settled_times_out(client):
    with patch.object(client, "read_entity_statuses", return_value=[ACTIVE]), patch(
        "gluesync_scheduler.core.play_pause.time.sleep"
    ), patch("gluesync_scheduler.core.play_pause.time.time", side_effect=_time_then_expire(0, 0.1, 10)):
        assert client._wait_for_entities_settled("p1", ["e1"], timeout=1, poll_interval=0) is False


def test_redo_entity_aborts_when_pause_fails(client):
    with patch.object(client, "stop_entity", return_value=False) as stop, patch.object(
        client, "fetch_core_hub"
    ) as fetch:
        assert client.redo_entity("p1", "e1", with_snapshot=True) is False
        stop.assert_called_once_with("p1", "e1")
        fetch.assert_not_called()


def test_redo_entity_aborts_when_hold_times_out(client):
    with patch.object(client, "stop_entity", return_value=True), patch.object(
        client, "_wait_for_entities_settled", return_value=False
    ), patch.object(client, "fetch_core_hub") as fetch:
        assert client.redo_entity("p1", "e1") is False
        fetch.assert_not_called()


def test_redo_entity_posts_redo_after_hold(client):
    with patch.object(client, "stop_entity", return_value=True), patch.object(
        client, "_wait_for_entities_settled", return_value=True
    ), patch.object(
        client, "fetch_core_hub", return_value={"status": "success"}
    ) as fetch:
        assert client.redo_entity("p1", "e1", with_snapshot=True, snapshot_write_method="INSERT") is True
        fetch.assert_called_once()
        args, kwargs = fetch.call_args
        assert args[0] == "/pipelines/p1/commands/sync/redo"
        assert kwargs["method"] == "POST"
        assert kwargs["params"]["entity"] == "e1"
        assert kwargs["params"]["withSnapshot"] == "true"
        assert kwargs["params"]["snapshotWriteMethod"] == "INSERT"


def test_redo_pipeline_aborts_when_pause_fails(client):
    with patch.object(client, "stop_pipeline", return_value=False), patch.object(
        client, "fetch_core_hub"
    ) as fetch:
        assert client.redo_pipeline("p1") is False
        fetch.assert_not_called()


def test_redo_group_aborts_when_pause_fails(client):
    with patch.object(client, "stop_group", return_value=False), patch.object(
        client, "fetch_core_hub"
    ) as fetch:
        assert client.redo_group("p1", "g1") is False
        fetch.assert_not_called()


def test_build_success_response_preserves_json_list():
    from gluesync_scheduler.core.play_pause import _build_success_response

    class _Resp:
        status_code = 200
        text = "[{}]"
        def json(self):
            return [HOLD]

    out = _build_success_response(_Resp())
    assert out["status"] == "success"
    assert out["entities"] == [HOLD]


def test_build_success_response_preserves_wrapped_list_keys():
    from gluesync_scheduler.core.play_pause import _build_success_response

    class _Resp:
        status_code = 200
        text = "{}"
        def json(self):
            return {"entities": [HOLD], "name": "p1"}

    out = _build_success_response(_Resp())
    assert out["entities"] == [HOLD]
    assert out["name"] == "p1"


def test_pending_settled_ids_ignores_a_never_started_entity(client):
    # Core Hub lists only the entities that were started at least once.
    active = {**ACTIVE, "entityId": "a1"}
    assert client._pending_settled_ids([HOLD, active], {"e1", "a1", "never-started"}) == {"a1"}


# --- redo_group and redo_pipeline against the answers of a real Core Hub ---

ENTITIES = [("e1", "g1"), ("n1", "g1"), ("e2", "g2")]  # n1 was never started: it has no status
SUMMARY = [{"entityId": e, "entityName": e, "groupId": g} for e, g in ENTITIES]
FULL_LIST = [{"entity": entity} for entity in SUMMARY]


def _status(entity_id, active=False):
    return {"entityId": entity_id, "isSyncActive": active, "isMigrationActive": False, "errorState": None}


def _ok(entries):
    return {"status": "success", "status_code": 200, "entities": entries}


def _refused(code):
    return {"status": "error", "status_code": code, "error": "request_failed", "message": '{"message": "refused"}'}


class Hub:
    """Answers each GET route with its answers in order (the last one repeats) and accepts every command.

    A route without answers is a 404, as /config/entities is on every Core Hub.
    """

    def __init__(self, **routes):
        self.routes = {name.replace("_", "-"): list(answers) for name, answers in routes.items()}
        self.calls = []

    def fetch(self, path, method="GET", **_kwargs):
        name = path.removeprefix("/pipelines/p1/").removeprefix("commands/sync/")
        self.calls.append(name)
        if method == "POST":
            return {"status": "success", "status_code": 202}
        answers = self.routes.get(name)
        if not answers:
            return _refused(404)
        return answers.pop(0) if len(answers) > 1 else answers[0]


REDOS = [
    pytest.param("redo_group", ("p1", "g1"), "stop-group", "redo-group", id="group"),
    pytest.param("redo_pipeline", ("p1",), "stop", "redo", id="pipeline"),
]


def _redo(client, hub, method, args):
    """Runs the redo on a clock that only sleeping moves, one second per poll."""
    clock = [1000.0]

    def sleep(_seconds):
        clock[0] += 1

    with patch.object(client, "fetch_core_hub", side_effect=hub.fetch), patch(
        "gluesync_scheduler.core.play_pause.time.sleep", side_effect=sleep
    ), patch("gluesync_scheduler.core.play_pause.time.time", side_effect=lambda: clock[0]):
        return getattr(client, method)(*args, with_snapshot=True)


@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_waits_until_the_entities_are_paused(client, method, args, stop, redo):
    hub = Hub(entities_summary=[_ok(SUMMARY)],
              entities_status=[_ok([_status("e1", active=True), _status("e2")]), _ok([_status("e1"), _status("e2")])])
    assert _redo(client, hub, method, args) is True
    assert hub.calls == [stop, "entities-summary", "entities-status", "entities-status", redo]


@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_is_not_sent_while_an_entity_stays_active(client, method, args, stop, redo):
    hub = Hub(entities_summary=[_ok(SUMMARY)], entities_status=[_ok([_status("e1", active=True)])])
    assert _redo(client, hub, method, args) is False
    assert redo not in hub.calls
    # The run event reports the reason without an HTTP status: Core Hub refused nothing.
    assert recent_core_hub_failure("p1", 0) == (
        "Redo not sent, what was stopped stays stopped. Entities still active 2 s after the stop: e1", None)


@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_reads_the_full_list_of_an_older_core_hub(client, method, args, stop, redo):
    hub = Hub(entities=[_ok(FULL_LIST)],
              entities_status=[_ok([_status("e1", active=True)]), _ok([_status("e1")])])
    assert _redo(client, hub, method, args) is True
    assert hub.calls == [stop, "entities-summary", "entities", "entities-status", "entities-status", redo]


@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_does_not_take_a_failed_status_read_for_paused(client, method, args, stop, redo):
    hub = Hub(entities_summary=[_ok(SUMMARY)], entities_status=[_refused(500), _refused(403), None, _ok([_status("e1")])])
    with patch.dict(os.environ, {"CHRONOS_REDO_PAUSE_TIMEOUT": "10"}):
        assert _redo(client, hub, method, args) is True
    assert hub.calls == [stop, "entities-summary"] + ["entities-status"] * 4 + [redo]


@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_goes_on_when_core_hub_has_no_entity_status(client, method, args, stop, redo):
    # Core Hub before 2.2.9.
    hub = Hub(entities=[_ok(FULL_LIST)])
    assert _redo(client, hub, method, args) is True
    assert hub.calls == [stop, "entities-summary", "entities", "entities-status", redo]


@pytest.mark.parametrize("answer", [_refused(403), _ok([])])
@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_goes_on_when_the_entities_are_unknown(client, method, args, stop, redo, answer):
    hub = Hub(entities_summary=[answer])
    assert _redo(client, hub, method, args) is True
    assert hub.calls == [stop, "entities-summary", redo]


@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_reads_the_entities_again_after_a_failed_read(client, method, args, stop, redo):
    hub = Hub(entities_summary=[_refused(500), None, _ok(SUMMARY)],
              entities_status=[_ok([_status("e1", active=True)]), _ok([_status("e1")])])
    with patch.dict(os.environ, {"CHRONOS_REDO_PAUSE_TIMEOUT": "10"}):
        assert _redo(client, hub, method, args) is True
    assert hub.calls == [stop] + ["entities-summary"] * 3 + ["entities-status"] * 2 + [redo]


@pytest.mark.parametrize("summary,unread", [(None, "entity list"), (_ok(SUMMARY), "entity status")])
@pytest.mark.parametrize("method,args,stop,redo", REDOS)
def test_redo_is_not_sent_when_core_hub_cannot_be_read(client, method, args, stop, redo, summary, unread):
    hub = Hub(entities_summary=[summary], entities_status=[None])
    assert _redo(client, hub, method, args) is False
    assert recent_core_hub_error("p1", 0) == f"Redo not sent, what was stopped stays stopped. Core Hub's {unread} could not be read for 2 s after the stop"
    assert redo not in hub.calls


def test_a_failed_last_read_does_not_hide_the_entity_that_stays_active(client):
    hub = Hub(entities_summary=[_ok(SUMMARY)], entities_status=[_ok([_status("e1", active=True)]), _refused(500)])
    assert _redo(client, hub, "redo_group", ("p1", "g1")) is False
    assert recent_core_hub_error("p1", 0) == "Redo not sent, what was stopped stays stopped. Entities still active 2 s after the stop: e1"


class RememberingHub(Hub):
    """Keeps the errors as fetch_core_hub does."""

    def fetch(self, path, method="GET", **kwargs):
        answer = super().fetch(path, method, **kwargs)
        if answer["status"] == "error":
            play_pause._remember_hub_error(f"http://hub{path}", answer["status_code"], "database is locked")
        return answer


def test_an_unread_status_keeps_the_answer_of_core_hub(client):
    hub = RememberingHub(entities_summary=[_ok(SUMMARY)], entities_status=[_refused(500)])
    assert _redo(client, hub, "redo_group", ("p1", "g1")) is False
    assert recent_core_hub_error("p1", 0) == (
        "Redo not sent, what was stopped stays stopped. "
        "Core Hub's entity status could not be read for 2 s after the stop (Core Hub answered 500: database is locked)")


@pytest.mark.parametrize("lists", [
    {"entities_summary": [_ok(SUMMARY), _refused(500), _ok(SUMMARY)]},
    {"entities": [_ok(FULL_LIST)]},  # an older Core Hub: entities-summary is a 404 each time
])
def test_a_read_that_recovers_does_not_replace_the_reason_of_another_group(client, lists):
    active = _ok([_status("e1", active=True), _status("e2")])
    hub = RememberingHub(entities_status=[active, active, active, _refused(500), active], **lists)
    assert _redo(client, hub, "redo_group", ("p1", "g1")) is False
    assert _redo(client, hub, "redo_group", ("p1", "g2")) is True
    assert recent_core_hub_error("p1", 0) == "Redo not sent, what was stopped stays stopped. Entities still active 2 s after the stop: e1"


def test_the_list_and_the_status_share_the_timeout(client):
    hub = Hub(entities_summary=[None, _ok(SUMMARY)], entities_status=[_ok([_status("e1", active=True)])])
    assert _redo(client, hub, "redo_group", ("p1", "g1")) is False
    assert hub.calls == ["stop-group"] + ["entities-summary"] * 2 + ["entities-status"] * 2


@pytest.mark.parametrize("value", ["", "60s", "0", "-1", "nan", "inf", "-inf"])
def test_redo_uses_the_defaults_when_its_settings_are_not_positive_numbers(client, value):
    hub = Hub(entities_summary=[_ok(SUMMARY)], entities_status=[_ok([_status("e1", active=True)]), _ok([_status("e1")])])
    with patch.dict(os.environ, {"CHRONOS_REDO_PAUSE_TIMEOUT": value, "CHRONOS_REDO_POLL_INTERVAL": value}):
        assert _redo(client, hub, "redo_group", ("p1", "g1")) is True
        assert (redo_pause_timeout_seconds(), redo_poll_seconds()) == (60, 5)


def test_redo_gives_the_full_list_of_an_older_core_hub_the_time_of_a_command(client, monkeypatch):
    monkeypatch.setenv("CHRONOS_COREHUB_TIMEOUT", "300")
    hub = Hub(entities=[_ok(FULL_LIST)], entities_status=[_ok([])])
    timeouts = {}

    def fetch(path, method="GET", **kwargs):
        timeouts[path.rsplit("/", 1)[1]] = kwargs.get("timeout")
        return hub.fetch(path, method, **kwargs)

    with patch.object(client, "fetch_core_hub", side_effect=fetch):
        assert client.redo_group("p1", "g1") is True
    assert (timeouts["entities-summary"], timeouts["entities"], timeouts["entities-status"]) == (30, 300, 30)


def test_redo_group_ignores_the_entities_of_other_groups(client):
    hub = Hub(entities_summary=[_ok(SUMMARY)], entities_status=[_ok([_status("e1"), _status("e2", active=True)])])
    assert _redo(client, hub, "redo_group", ("p1", "g1")) is True


@pytest.mark.parametrize("value", ["core-hub", "http://core-hub", "http://core-hub:1717"])
def test_client_completes_the_core_hub_address(monkeypatch, value):
    monkeypatch.setenv("GLUESYNC_HOST", value)
    monkeypatch.setenv("SSL_ENABLED", "false")
    monkeypatch.setattr(CoreHubClient, "_instance", None)
    monkeypatch.setattr(CoreHubClient, "_discovered_url", None)
    assert CoreHubClient().base_url == "http://core-hub:1717"
