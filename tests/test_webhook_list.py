"""Core Hub keeps one webhook list, which Chronos reads, changes and saves whole: what Chronos cannot read it never saves."""

import asyncio
import itertools
import threading
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import requests
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from gluesync_scheduler.models.models import Base, TriggerFlow
from gluesync_scheduler.models.trigger_schemas import TriggerFlowCreate, TriggerFlowUpdate
from gluesync_scheduler.services import chain_execution_service
from gluesync_scheduler.services.chain_execution_service import ChainExecutionService, platform_webhook_secret
from gluesync_scheduler.services.trigger_flow_service import TriggerFlowService

CUSTOMER = {"id": "customer-alerts", "webhookUrl": "https://example.com/hook"}
NEW = {"id": "chronos-sync-7", "webhookUrl": "{{chronos_address}}/api/webhooks/notify"}
SECRET = "s3cret-header"
PLATFORM = {"id": "chronos-platform-1", "customHeaders": {"X-Chronos-Webhook-Secret": SECRET}}


def _not_json():
    raise ValueError("not JSON")


UNREADABLE = {
    "an error": (500, lambda: {"message": "Something went wrong"}),
    "a refusal with a list": (403, lambda: []),
    "no JSON": (200, _not_json),
    "no list": (200, lambda: {"customHeaders": {"Authorization": SECRET}}),
}


def _named(answer):
    return f"HTTP {answer[0]}" + (", but no list" if answer[0] == 200 else "")


class CoreHub:
    """Answers the reads with ``unreadable`` in turn, each after ``seconds``, then with the list it holds.

    The first ``lost_saves`` saves get no answer.
    """

    def __init__(self, webhooks, *unreadable, lost_saves=0, seconds=0):
        self.webhooks = webhooks
        self.stored = {NEW["id"]: NEW}  # what the database of Chronos asks for
        self.lost_saves = lost_saves
        self.seconds = seconds
        self.now = 0
        self.unreadable = list(unreadable)
        self.reads = 0
        self.saves = 0

    def headers(self):
        return {}

    def get(self, _url, **_options):
        self.reads += 1
        self.now += self.seconds
        status, body = self.unreadable.pop(0) if self.unreadable else (200, lambda: list(self.webhooks))
        if status is None:
            body()
        return SimpleNamespace(status_code=status, json=body, text=f"body with {SECRET}")

    def put(self, _url, json, **_options):
        self.saves += 1
        self.webhooks = json
        if self.saves <= self.lost_saves:
            _dropped()
        return SimpleNamespace(status_code=202, text="")


async def _no_wait(_seconds):
    """Stands in for the pause between two attempts."""


@pytest.fixture
def connect():
    patches = []

    def _connect(hub):
        for target, name, value in (
            (chain_execution_service, "_get_corehub_base", lambda: "http://hub"),
            (chain_execution_service, "_get_corehub_auth_headers", hub.headers),
            (chain_execution_service.requests, "get", hub.get),
            (chain_execution_service.requests, "put", hub.put),
            (chain_execution_service.asyncio, "sleep", _no_wait),
            (chain_execution_service, "time", SimpleNamespace(monotonic=lambda: hub.now)),
            (ChainExecutionService, "_stored_webhooks", staticmethod(lambda: (hub.stored, set()))),
        ):
            patches.append(patch.object(target, name, value))
            patches[-1].start()
        return ChainExecutionService()

    yield _connect
    for started in reversed(patches):
        started.stop()


def _register(service, event_id=7):
    try:
        registered = asyncio.run(service._register_corehub_webhook(event_id))
        return registered, service._webhook_errors.get(event_id)
    finally:
        service._webhook_errors.pop(event_id, None)


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_a_list_that_cannot_be_read_is_never_saved(connect, caplog, answer):
    hub = CoreHub([CUSTOMER], *[answer] * 3)
    registered, error = _register(connect(hub))
    assert hub.webhooks == [CUSTOMER]
    assert (registered, hub.reads, hub.saves) == (None, 3, 0)
    assert error == f"Core Hub's webhook list could not be read ({_named(answer)})"
    assert SECRET not in caplog.text


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_a_list_read_at_the_next_attempt_keeps_every_webhook(connect, answer):
    hub = CoreHub([CUSTOMER], answer)
    assert _register(connect(hub)) == (NEW["id"], None)
    assert hub.webhooks == [CUSTOMER, NEW]


def _dropped():
    raise requests.ConnectionError("connection reset")


def _timeout():
    raise requests.ReadTimeout("read timed out")


def test_a_read_on_a_dropped_connection_is_tried_again(connect):
    hub = CoreHub([CUSTOMER], (None, _dropped))
    assert _register(connect(hub)) == (NEW["id"], None)
    assert hub.webhooks == [CUSTOMER, NEW]


@pytest.mark.parametrize("answer, seconds, reads", [
    ((None, _timeout), 10, 1),
    ((None, _dropped), 10, 1),  # what requests raises when the answer stops half-way
    (UNREADABLE["an error"], 8, 2),
], ids=["timeout", "answer stops half-way", "slow error"])
def test_slow_failures_are_not_tried_three_times(connect, answer, seconds, reads):
    """Saving a job waits for the registration, on the event loop: until it ends Chronos answers nothing else."""
    hub = CoreHub([CUSTOMER], *[answer] * 3, seconds=seconds)
    registered, error = _register(connect(hub))
    assert (registered, hub.webhooks, hub.reads, hub.saves) == (None, [CUSTOMER], reads, 0)
    assert error


def test_a_save_on_a_dropped_connection_is_tried_again_and_adds_the_webhook_once(connect):
    hub = CoreHub([CUSTOMER], lost_saves=1)
    assert _register(connect(hub)) == (NEW["id"], None)
    assert (hub.webhooks, hub.saves) == ([CUSTOMER, NEW], 2)


@pytest.mark.parametrize("refusals, result, webhooks", [
    (1, (NEW["id"], None), [CUSTOMER, NEW]),
    (3, (None, "HTTP 503: try later"), [CUSTOMER]),
], ids=["once", "always"])
def test_a_refused_save_is_tried_again(connect, refusals, result, webhooks):
    hub = CoreHub([CUSTOMER])
    service = connect(hub)
    answers = [lambda *_args, **_options: SimpleNamespace(status_code=503, text="try later")] * refusals + [hub.put]
    with patch.object(chain_execution_service.requests, "put", side_effect=lambda *args, **options: answers.pop(0)(*args, **options)):
        assert _register(service) == result
    assert (hub.webhooks, hub.reads) == (webhooks, min(refusals + 1, 3))


def test_the_first_webhook_is_added_to_an_empty_list(connect):
    hub = CoreHub([])
    assert _register(connect(hub)) == (NEW["id"], None)
    assert hub.webhooks == [NEW]


@pytest.mark.parametrize("failed_reads, registered, webhook_ids", [
    (1, "chronos-platform-1", [CUSTOMER["id"], "chronos-platform-1"]),
    (3, None, [CUSTOMER["id"]]),
], ids=["read at the next attempt", "never read"])
def test_a_platform_event_webhook_keeps_the_list_too(connect, caplog, failed_reads, registered, webhook_ids):
    hub = CoreHub([CUSTOMER], *[UNREADABLE["an error"]] * failed_reads)
    service = connect(hub)
    with patch.object(chain_execution_service, "_platform_event_webhook", return_value=PLATFORM):
        assert asyncio.run(service._register_platform_event_webhook(1)) == registered
    assert [webhook["id"] for webhook in hub.webhooks] == webhook_ids
    assert (f"Failed to register platform event webhook (attempt {failed_reads}/3): "
            "Core Hub's webhook list could not be read (HTTP 500)") in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_removing_a_webhook_saves_nothing_when_the_list_cannot_be_read(connect, caplog, answer):
    hub = CoreHub([CUSTOMER, NEW], answer)
    asyncio.run(connect(hub)._delete_webhooks_batch([NEW["id"]]))
    assert (hub.webhooks, hub.saves) == ([CUSTOMER, NEW], 0)
    assert f"webhook list for batch delete: {_named(answer)}" in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_the_cleanup_at_startup_saves_nothing_when_the_list_cannot_be_read(connect, caplog, answer):
    hub = CoreHub([CUSTOMER], answer)
    service = connect(hub)
    assert asyncio.run(service.cleanup_stale_webhooks()) == 0
    assert (hub.webhooks, hub.saves) == ([CUSTOMER], 0)
    assert f"webhook list for cleanup: {_named(answer)}" in caplog.text
    assert SECRET not in caplog.text


class BusyCoreHub(CoreHub):
    """Holds its answers until ``changes`` changes of the list have begun, and takes none that is not under the lock."""

    def __init__(self, webhooks, changes):
        super().__init__(webhooks)
        self.changes = changes
        self.begun = itertools.count(1)
        self.all_begun = threading.Event()
        self.reading = threading.Event()

    def headers(self):
        """Stands in for the headers of a change, which it asks for just before it takes the lock."""
        if next(self.begun) >= self.changes:
            self.all_begun.set()
        return {}

    def get(self, url, **options):
        assert chain_execution_service._webhook_list_lock.locked()
        self.reading.set()
        assert self.all_begun.wait(5)
        return super().get(url, **options)

    def put(self, url, json, **options):
        assert chain_execution_service._webhook_list_lock.locked()
        return super().put(url, json, **options)


def _finish(*targets):
    """Runs each target in a thread of its own, and fails when one hangs."""
    threads = [threading.Thread(target=target, daemon=True) for target in targets]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5)
    assert not any(thread.is_alive() for thread in threads), "a change of the webhook list hangs"


def _save_a_job_during(service, hub, change):
    """Begins ``change`` on an event loop, then blocks this loop with the registration a saved job needs."""
    async def _main():
        begun = asyncio.create_task(change())
        await asyncio.to_thread(hub.reading.wait, 5)
        chain_execution_service._run_coroutine_blocking(
            lambda: service._register_corehub_webhook(7), "not registered")
        await begun

    _finish(lambda: asyncio.run(_main()))


def test_webhooks_registered_at_the_same_moment_are_all_kept(connect):
    """Each request that saves a job changes the list on an event loop of its own."""
    hub = BusyCoreHub([CUSTOMER], changes=4)
    service = connect(hub)
    hub.stored = {f"chronos-sync-{event_id}": {"id": f"chronos-sync-{event_id}"} for event_id in range(4)}
    registered = []

    def _save(event_id):
        registered.append(asyncio.run(service._register_corehub_webhook(event_id)))

    _finish(*[lambda event_id=event_id: _save(event_id) for event_id in range(4)])
    assert sorted(registered) == list(hub.stored)
    assert sorted(webhook["id"] for webhook in hub.webhooks) == sorted([CUSTOMER["id"], *registered])


def test_a_job_saved_while_the_event_loop_changes_the_list_does_not_wait_for_itself(connect):
    """Saving a job blocks the event loop, so a change that this loop has begun must end without it."""
    hub = BusyCoreHub([CUSTOMER, {"id": "chronos-sync-old"}], changes=2)
    service = connect(hub)
    _save_a_job_during(service, hub, lambda: service._delete_webhooks_batch(["chronos-sync-old"]))
    assert hub.webhooks == [CUSTOMER, NEW]


def test_the_cleanup_at_startup_keeps_the_error_of_a_later_registration(connect):
    hub = BusyCoreHub([CUSTOMER], changes=2)
    service = connect(hub)
    stored = {"id": NEW["id"], "customHeaders": {"X-Event-ID": "7"}}
    hub.stored = {NEW["id"]: stored}
    save, refusal = hub.put, SimpleNamespace(status_code=500, text="boom")
    with patch.object(chain_execution_service.requests, "put",
                      side_effect=lambda *args, **options: refusal if hub.saves else save(*args, **options)), \
            patch.dict(ChainExecutionService._webhook_errors, clear=True):
        _save_a_job_during(service, hub, service.cleanup_stale_webhooks)
        assert ChainExecutionService._webhook_errors == {7: "HTTP 500: boom"}
    assert hub.webhooks == [CUSTOMER, stored]


@pytest.fixture
def database():
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine)
    with patch("gluesync_scheduler.db.database.SessionLocal", session_factory):
        yield session_factory
    engine.dispose()


def _regenerate_the_token(db):
    db.query(TriggerFlow).update({"secret_token": "new"})


def _listen_for_another_event(db):
    db.query(TriggerFlow).update({"platform_event": "ENTITY_CDC_STOPPED"})


def _delete_the_flow(db):
    db.query(TriggerFlow).delete()


def _clear_the_event(db):
    db.query(TriggerFlow).update({"platform_event": None})


@pytest.mark.parametrize("edit, token, event", [
    (_regenerate_the_token, "new", "TABLE_TRUNCATED"),
    (_listen_for_another_event, "old", "ENTITY_CDC_STOPPED"),
    (_delete_the_flow, None, None),
    (_clear_the_event, None, None),
], ids=["token", "event", "deleted", "event cleared"])
def test_a_flow_edited_between_two_attempts_is_registered_as_it_is_now(connect, database, edit, token, event):
    """At startup the flows are registered while the user can already edit them."""
    def _edit_then_fail():
        with database() as db:
            edit(db)
            db.commit()
        _dropped()

    with database() as db:
        db.add(TriggerFlow(id=1, name="flow", secret_token="old", platform_event="TABLE_TRUNCATED"))
        db.commit()
    hub = CoreHub([CUSTOMER], (None, _edit_then_fail))
    assert asyncio.run(connect(hub).reregister_platform_event_webhooks()) == (1 if token else 0)
    assert hub.webhooks[0] is CUSTOMER
    assert [(webhook["enabledEvents"], webhook["customHeaders"]["X-Chronos-Webhook-Secret"]) for webhook in hub.webhooks[1:]] \
        == ([([event], platform_webhook_secret(1, token))] if token else [])


@pytest.mark.parametrize("now", [{NEW["id"]: {**NEW, "pipelineFilter": ["r"]}}, {}], ids=["edited", "deleted"])
def test_an_event_edited_between_two_attempts_is_registered_as_it_is_now(connect, now):
    def _edit_then_fail():
        hub.stored = now
        _dropped()

    hub = CoreHub([CUSTOMER], (None, _edit_then_fail))
    assert _register(connect(hub)) == (NEW["id"] if now else None, None)
    assert hub.webhooks == [CUSTOMER, *now.values()]


def _create(session_factory, number):
    with session_factory() as db:
        TriggerFlowService(db).create_flow(TriggerFlowCreate(name=f"flow {number}", platform_event="TABLE_TRUNCATED", events=[
            {"task_type": "pipeline_stop", "pipeline_id": "p", "execution_mode": "async"}]))


def _regenerate(session_factory, number):
    with session_factory() as db:
        TriggerFlowService(db).regenerate_token(number)


def _change_the_event(session_factory, number):
    with session_factory() as db:
        TriggerFlowService(db).update_flow(number, TriggerFlowUpdate(platform_event="ENTITY_CDC_STOPPED"))


@pytest.mark.parametrize("save", [_create, _regenerate, _change_the_event])
def test_flows_that_wait_for_the_list_hold_no_database_connection(connect, tmp_path, save):
    """The change whose turn it is reads the database: the waiting ones must not hold every connection of the pool."""
    engine = create_engine(f"sqlite:///{tmp_path}/chronos.db", connect_args={"check_same_thread": False},
                           pool_size=2, max_overflow=0, pool_timeout=1)
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine)
    if save is not _create:
        with session_factory() as db:
            db.add_all(TriggerFlow(id=n, name=f"flow {n}", secret_token="old", platform_event="TABLE_TRUNCATED") for n in (1, 2))
            db.commit()
    hub = BusyCoreHub([CUSTOMER], changes=2)
    connect(hub)
    with patch("gluesync_scheduler.db.database.SessionLocal", session_factory):
        _finish(*[lambda number=number: save(session_factory, number) for number in (1, 2)])
    engine.dispose()
    assert sorted(webhook["id"] for webhook in hub.webhooks) == ["chronos-platform-1", "chronos-platform-2", CUSTOMER["id"]]
