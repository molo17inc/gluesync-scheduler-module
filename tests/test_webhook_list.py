"""Core Hub keeps one webhook list, which Chronos reads, changes and saves whole: what Chronos cannot read it never saves."""

import asyncio
import itertools
import threading
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import requests

from gluesync_scheduler.services import chain_execution_service
from gluesync_scheduler.services.chain_execution_service import ChainExecutionService

CUSTOMER = {"id": "customer-alerts", "webhookUrl": "https://example.com/hook"}
NEW = {"id": "chronos-sync-7", "webhookUrl": "{{chronos_address}}/api/webhooks/notify"}
SECRET = "s3cret-header"


def _not_json():
    raise ValueError("not JSON")


UNREADABLE = {
    "an error": (500, lambda: {"message": "Something went wrong"}),
    "a refusal with a list": (403, lambda: []),
    "no JSON": (200, _not_json),
    "no list": (200, lambda: {"customHeaders": {"Authorization": SECRET}}),
}


class CoreHub:
    """Answers the reads with ``unreadable`` in turn, each after ``seconds``, then with the list it holds.

    The first ``lost_saves`` saves get no answer.
    """

    def __init__(self, webhooks, *unreadable, lost_saves=0, seconds=0):
        self.webhooks = webhooks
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
        ):
            patches.append(patch.object(target, name, value))
            patches[-1].start()
        return ChainExecutionService()

    yield _connect
    for started in reversed(patches):
        started.stop()


def _register(service, event_id=7):
    try:
        registered = asyncio.run(service._register_corehub_webhook(SimpleNamespace(id=event_id), NEW))
        return registered, service._webhook_errors.get(event_id)
    finally:
        service._webhook_errors.pop(event_id, None)


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_a_list_that_cannot_be_read_is_never_saved(connect, caplog, answer):
    hub = CoreHub([CUSTOMER], *[answer] * 3)
    registered, error = _register(connect(hub))
    assert hub.webhooks == [CUSTOMER]
    assert (registered, hub.reads, hub.saves) == (None, 3, 0)
    assert error == f"Core Hub's webhook list could not be read (HTTP {answer[0]})"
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
    with patch.object(chain_execution_service, "_flow_webhook_secret", return_value=SECRET):
        assert asyncio.run(service._register_platform_event_webhook(1, "TABLE_TRUNCATED")) == registered
    assert [webhook["id"] for webhook in hub.webhooks] == webhook_ids
    assert (f"Failed to register platform event webhook (attempt {failed_reads}/3): "
            "Core Hub's webhook list could not be read (HTTP 500)") in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_removing_a_webhook_saves_nothing_when_the_list_cannot_be_read(connect, caplog, answer):
    hub = CoreHub([CUSTOMER, NEW], answer)
    asyncio.run(connect(hub)._delete_webhooks_batch([NEW["id"]]))
    assert (hub.webhooks, hub.saves) == ([CUSTOMER, NEW], 0)
    assert f"webhook list for batch delete: HTTP {answer[0]}" in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.parametrize("answer", UNREADABLE.values(), ids=UNREADABLE)
def test_the_cleanup_at_startup_saves_nothing_when_the_list_cannot_be_read(connect, caplog, answer):
    hub = CoreHub([CUSTOMER], answer)
    service = connect(hub)
    with patch.object(ChainExecutionService, "_stored_webhooks", return_value=({NEW["id"]: NEW}, set())):
        assert asyncio.run(service.cleanup_stale_webhooks()) == 0
    assert (hub.webhooks, hub.saves) == ([CUSTOMER], 0)
    assert f"webhook list for cleanup: HTTP {answer[0]}" in caplog.text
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
            lambda: service._register_corehub_webhook(SimpleNamespace(id=7), NEW), "not registered")
        await begun

    _finish(lambda: asyncio.run(_main()))


def test_webhooks_registered_at_the_same_moment_are_all_kept(connect):
    """Each request that saves a job changes the list on an event loop of its own."""
    hub = BusyCoreHub([CUSTOMER], changes=4)
    service = connect(hub)
    new = [{"id": f"chronos-sync-{event_id}"} for event_id in range(4)]
    registered = []

    def _save(event_id):
        registered.append(asyncio.run(service._register_corehub_webhook(SimpleNamespace(id=event_id), new[event_id])))

    _finish(*[lambda event_id=event_id: _save(event_id) for event_id in range(4)])
    assert sorted(registered) == [webhook["id"] for webhook in new]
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
    save, refusal = hub.put, SimpleNamespace(status_code=500, text="boom")
    with patch.object(ChainExecutionService, "_stored_webhooks", return_value=({NEW["id"]: stored}, set())), \
            patch.object(chain_execution_service.requests, "put",
                         side_effect=lambda *args, **options: refusal if hub.saves else save(*args, **options)), \
            patch.dict(ChainExecutionService._webhook_errors, clear=True):
        _save_a_job_during(service, hub, service.cleanup_stale_webhooks)
        assert ChainExecutionService._webhook_errors == {7: "HTTP 500: boom"}
    assert hub.webhooks == [CUSTOMER, stored]
