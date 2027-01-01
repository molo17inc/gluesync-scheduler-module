#!/usr/bin/env python3
"""Chronos has one CoreHub client and one login at a time, and always gets back.

The tests run on a clock of their own: a long outage takes a moment.
"""

import asyncio
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, MagicMock

import pytest

import gluesync_scheduler.core.gluesync_sdk_client as sdk_module
from gluesync_scheduler.core.gluesync_sdk_client import (
    GluesyncAuthenticationError,
    GluesyncConnectionError,
    GluesyncSDKClient,
)
from gluesync_scheduler.core import app as app_module
from gluesync_scheduler.core import play_pause
from gluesync_scheduler.core.health_check import CoreHubHealthCheck
from gluesync_scheduler.core.play_pause import CoreHubClient

MINUTE = 60
HOUR = 60 * MINUTE
OUTAGE = 30 * MINUTE


def new_test_clock_loop():
    """An event loop whose clock jumps to the next timer instead of waiting for it."""
    loop = asyncio.new_event_loop()
    now = loop.time()
    real_select = loop._selector.select

    def select(timeout=None):
        nonlocal now
        assert timeout is not None, "nothing left to run: the test would hang"
        now += max(timeout, 0)
        return real_select(0)

    loop.time = lambda: now
    loop._selector.select = select
    return loop


def run_on_test_clock(scenario):
    """Run a coroutine on a loop of its own with the test clock."""
    loop = new_test_clock_loop()
    try:
        return loop.run_until_complete(asyncio.wait_for(scenario, 100 * HOUR))
    finally:
        for task in asyncio.all_tasks(loop):
            task.cancel()
        loop.run_until_complete(asyncio.sleep(0))
        loop.close()


class FakeHub:
    """A CoreHub, and all the SDK clients Chronos made for it."""

    def __init__(self):
        self.failure = None  # what connect() raises, or None when CoreHub answers
        self.unusable = None  # what the constructor of a client raises
        self.clients = []
        self.attempts = []  # when each connection was attempted
        self.tokens = 0
        self.back_since = 0
        self.delay = 0.1  # of each answer; 0 for a test on a loop with the real clock
        self.most_active = 0

    def count_active(self):
        active = sum(client.is_active for client in self.clients)
        self.most_active = max(self.most_active, active)

    @property
    def connected(self):
        return [client for client in self.clients if client.is_connected]

    async def discover(self):
        """Listen for 15 seconds, as the SDK does, for an address that CoreHub sends every 6.1 seconds."""
        for _ in range(150):
            await asyncio.sleep(0.1)
            if self.failure is None and asyncio.get_running_loop().time() - self.back_since > 6.1:
                return "core-hub.test"
        raise GluesyncConnectionError("Failed to discover CoreHub")

    async def handshake(self):
        loop = asyncio.get_running_loop()
        self.attempts.append(loop.time())
        await asyncio.sleep(self.delay)
        if self.failure is not None:
            raise self.failure
        self.tokens += 1
        return f"token-{self.tokens}"

    def lose_connections(self):
        for client in self.connected:
            client.lose_connection()


class FakeClient:
    """Behaves as the SDK's GluesyncClient: it restores a lost connection by itself until disconnect()."""

    def __init__(self, hub, host):
        if hub.unusable is not None:
            raise hub.unusable
        self.hub = hub
        self.host = host
        self.port = 1717
        self.is_connected = False
        self.is_connecting = False
        self.token = None
        self._reconnecting = False
        self.reconnection = None
        self.reconnects = True
        self.on_connected = self.on_disconnected = self.on_error = None
        hub.clients.append(self)

    @property
    def is_active(self):
        return self.is_connected or self.is_connecting or self._reconnecting

    def get_connection_headers(self):
        return {}

    async def connect(self):
        self.is_connecting = True
        self.hub.count_active()
        try:
            if self.host is None:
                self.host = await self.hub.discover()
            self.token = await self.hub.handshake()
            self.is_connected = True
        finally:
            self.is_connecting = False
        if self.on_connected:
            await self.on_connected(self.token)
        return self.token

    def lose_connection(self):
        self.is_connected = False
        self._reconnecting = self.reconnects
        self.reconnection = asyncio.ensure_future(self._lost())

    async def _lost(self):
        if self.on_disconnected:
            await self.on_disconnected("connection lost")
        delay = 1
        while self._reconnecting:
            self.hub.count_active()
            try:
                self.token = await self.hub.handshake()
            except Exception:
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30)  # the longest waits that an SDK version has
                continue
            self.is_connected = True
            self._reconnecting = False
            if self.on_connected:
                await self.on_connected(self.token)

    async def disconnect(self):
        self._reconnecting = False
        if self.reconnection is not None:
            self.reconnection.cancel()
        await asyncio.sleep(self.hub.delay)
        self.is_connected = False


@pytest.fixture
def hub(monkeypatch):
    hub = FakeHub()
    monkeypatch.setenv("SSL_ENABLED", "false")
    monkeypatch.setenv("GLUESYNC_HOST", "http://core-hub.test:1717")
    monkeypatch.setattr(sdk_module, "GluesyncClient", lambda **args: FakeClient(hub, args["host"]))
    return hub


@pytest.fixture
def sdk(monkeypatch, hub):
    """A wrapper of its own, which the health check uses too."""
    sdk = GluesyncSDKClient()
    monkeypatch.setattr(sdk_module, "gluesync_sdk_client", sdk)
    return sdk


async def _forced_login(sdk, **args):
    """What a job does after a 401; it goes on without a login when there is none in time."""
    try:
        await sdk.initialize(force_reconnect=True, **args)
    except (GluesyncConnectionError, GluesyncAuthenticationError):
        pass


async def _schedule(sdk, every=10):
    """Runs that come due during an outage: each finds no token, gets a 401 and forces a login."""
    runs = set()
    while True:
        if not sdk.token:
            run = asyncio.ensure_future(_forced_login(sdk))
            runs.add(run)
            run.add_done_callback(runs.discard)
        await asyncio.sleep(every)


REFUSALS = [
    GluesyncConnectionError("connection refused"),
    GluesyncAuthenticationError("License not valid or expired"),
    GluesyncConnectionError("Failed to discover CoreHub"),
    RuntimeError("keystore not readable"),
]


@pytest.mark.parametrize("failure", REFUSALS, ids=lambda failure: type(failure).__name__ + str(failure)[:12])
@pytest.mark.parametrize("started", ["connected", "CoreHub down"])
def test_one_client_and_one_retry_loop_during_a_long_outage_with_a_schedule(sdk, hub, failure, started):
    async def scenario():
        if started == "CoreHub down":
            hub.failure = failure
            startup = asyncio.ensure_future(sdk.initialize())
        else:
            await sdk.initialize()
            startup = asyncio.sleep(0)
        hub.failure = failure
        hub.attempts.clear()
        hub.lose_connections()

        health_check = CoreHubHealthCheck()
        checks = asyncio.ensure_future(health_check._run())
        schedule = asyncio.ensure_future(_schedule(sdk))
        await asyncio.sleep(OUTAGE)

        assert hub.most_active == 1
        # Waits of 10 to 20 seconds once they have grown, 15 on average: runs and checks add no attempt
        assert OUTAGE / 21 < len(hub.attempts) < OUTAGE / 13 + 20
        gaps = [after - before for before, after in zip(hub.attempts, hub.attempts[1:])]
        assert max(gaps) < 35

        hub.failure = None
        await asyncio.sleep(35)
        assert len(hub.connected) == 1
        assert hub.connected == [sdk.client]
        assert sdk.token == sdk.client.token
        await asyncio.gather(startup, return_exceptions=True)
        schedule.cancel()
        checks.cancel()

    run_on_test_clock(scenario())
    assert hub.most_active == 1


def test_forced_logins_at_once_share_one_login(sdk, hub):
    async def scenario():
        await sdk.initialize()
        refused = sdk.token
        await asyncio.gather(*(sdk.initialize(force_reconnect=True, rejected_token=refused) for _ in range(5)))
        assert len(hub.attempts) == 2
        assert sdk.token == "token-2"
        # A sixth one was slower to get its 401 for the same token
        await sdk.initialize(force_reconnect=True, rejected_token=refused)
        assert len(hub.attempts) == 2
        assert hub.connected == [sdk.client]

    run_on_test_clock(scenario())
    assert hub.most_active == 1


def test_a_run_without_a_token_does_not_replace_the_connection_that_came_back(sdk, hub):
    """It asked CoreHub with no token at all; meanwhile the SDK has reconnected."""
    async def scenario():
        await sdk.initialize()
        await sdk.initialize(force_reconnect=True, rejected_token="")
        assert sdk.token == "token-1"

    run_on_test_clock(scenario())
    assert len(hub.clients) == 1


def test_forced_login_waits_for_the_sdk_reconnection(sdk, hub):
    async def scenario():
        await sdk.initialize()
        client = sdk.client
        client.lose_connection()
        await asyncio.sleep(0)
        await sdk.initialize(force_reconnect=True, rejected_token="token-1")
        assert sdk.client is client
        assert sdk.token == "token-2"

    run_on_test_clock(scenario())


def test_forced_login_gives_up_waiting_but_the_login_goes_on(sdk, hub):
    async def scenario():
        await sdk.initialize()
        hub.failure = GluesyncConnectionError("connection refused")
        started = asyncio.get_running_loop().time()
        with pytest.raises(GluesyncConnectionError):
            await sdk.initialize(force_reconnect=True)
        # A job's thread waits for 30 seconds: it gets the reason, not a timeout
        assert asyncio.get_running_loop().time() - started < 30
        hub.failure = None
        await asyncio.sleep(31)
        assert sdk.token == "token-2"

    run_on_test_clock(scenario())


def test_new_client_takes_over_from_an_sdk_reconnection_that_lasts(sdk, hub):
    """The SDK goes on with the certificates it has read: only a new client reads the ones replaced since."""
    async def scenario():
        await sdk.initialize()
        old = sdk.client
        hub.failure = GluesyncConnectionError("certificate expired")
        old.lose_connection()
        await asyncio.sleep(sdk_module.SDK_RECONNECTION_PATIENCE_SECONDS - 1)
        await _forced_login(sdk)  # begins before the limit, ends after it
        assert sdk.client is not old
        assert not old.is_active
        hub.failure = None
        await asyncio.sleep(31)
        assert sdk.token

    run_on_test_clock(scenario())
    assert hub.most_active == 1


@pytest.mark.parametrize("host", ["http://core-hub.test:1717", ""], ids=["host", "discovery"])
@pytest.mark.parametrize("started", ["connected", "CoreHub down"])
# The last three are in the longest waits of a login that discovers CoreHub: a limit of 20 seconds fails there
@pytest.mark.parametrize("back_after", [*range(1, 100, 4), 116, 151, 186])
def test_run_that_comes_due_when_corehub_is_back_gets_a_token(sdk, hub, monkeypatch, host, started, back_after):
    """However long the wait is that the login, or the SDK, has just begun."""
    monkeypatch.setattr(sdk_module.random, "uniform", lambda _low, high: high)
    monkeypatch.setenv("GLUESYNC_HOST", host)

    async def scenario():
        if started == "CoreHub down":
            hub.failure = GluesyncConnectionError("connection refused")
            startup = asyncio.ensure_future(sdk.initialize())
        else:
            await sdk.initialize()
            startup = asyncio.sleep(0)
        hub.failure = GluesyncConnectionError("connection refused")
        hub.lose_connections()
        await asyncio.sleep(back_after)
        hub.failure = None
        hub.back_since = asyncio.get_running_loop().time()
        await sdk.initialize(force_reconnect=True, rejected_token="")
        assert sdk.token
        await startup

    run_on_test_clock(scenario())
    assert hub.most_active == 1


def test_health_check_logs_in_when_the_sdk_does_not_reconnect(sdk, hub):
    async def scenario():
        await sdk.initialize()
        sdk.client.reconnects = False
        sdk.client.lose_connection()
        await asyncio.sleep(1)
        assert sdk.needs_login
        await CoreHubHealthCheck()._check_once()
        assert sdk.token == "token-2"
        assert not sdk.needs_login

    run_on_test_clock(scenario())


def test_an_attempt_that_hangs_is_not_the_last(sdk, hub, monkeypatch):
    answers = hub.handshake

    async def hangs():
        monkeypatch.setattr(hub, "handshake", answers)
        await asyncio.Event().wait()

    async def scenario():
        hub.handshake = hangs
        await sdk.initialize()
        assert sdk.token == "token-1"

    run_on_test_clock(scenario())
    assert hub.most_active == 1


def test_connection_lost_right_after_the_login_is_another_attempt(sdk, hub):
    """The SDK has not said that it reconnects: the login goes on until a connection is live."""
    async def scenario():
        make = sdk_module.GluesyncClient

        def make_one_that_drops(**args):
            client = make(**args)
            if len(hub.clients) == 1:
                connect = client.connect

                async def connect_and_drop():
                    token = await connect()
                    client.lose_connection()
                    return token

                client.connect = connect_and_drop
            return client

        sdk_module.GluesyncClient = make_one_that_drops
        await sdk.initialize()
        assert hub.connected == [sdk.client]
        assert sdk.token == sdk.client.token == "token-2"

    run_on_test_clock(scenario())


def test_shutdown_ends_a_login_that_is_retrying(sdk, hub):
    async def scenario():
        hub.failure = GluesyncConnectionError("connection refused")
        startup = asyncio.ensure_future(sdk.initialize())
        await asyncio.sleep(100)
        await sdk.shutdown()
        await startup
        attempts = len(hub.attempts)
        await asyncio.sleep(HOUR)
        assert len(hub.attempts) == attempts
        assert not any(client.is_active for client in hub.clients)
        assert not sdk.needs_login

    run_on_test_clock(scenario())


def test_cancelled_caller_does_not_end_the_login(sdk, hub):
    async def scenario():
        hub.failure = GluesyncConnectionError("connection refused")
        startup = asyncio.ensure_future(sdk.initialize())
        await asyncio.sleep(10)
        startup.cancel()
        hub.failure = None
        await asyncio.sleep(31)
        assert sdk.token == "token-1"

    run_on_test_clock(scenario())


def test_request_login_from_the_loop_itself_starts_one_login(sdk, hub):
    async def scenario():
        await sdk.initialize()
        for _ in range(3):
            sdk.request_login("token-1")
        await asyncio.sleep(1)
        assert sdk.token == "token-2"
        sdk.request_login("token-1")
        await asyncio.sleep(1)
        assert sdk.token == "token-2"

    run_on_test_clock(scenario())
    assert hub.most_active == 1


def test_login_left_on_a_stopped_loop_does_not_block_the_next(sdk, hub):
    """The CLI job runner uses a loop per call: a login it left half-way never ends."""
    first = new_test_clock_loop()
    hub.failure = GluesyncConnectionError("connection refused")
    first.run_until_complete(asyncio.wait({first.create_task(sdk.initialize())}, timeout=10))
    hub.failure = None

    async def scenario():
        await sdk.initialize(force_reconnect=True)
        assert sdk.token == "token-1"

    try:
        run_on_test_clock(scenario())
        first.run_until_complete(asyncio.sleep(MINUTE))
        assert len(hub.connected) == 1
    finally:
        first.close()


def test_failed_attempts_are_logged_with_their_reason(sdk, hub, caplog):
    async def scenario():
        hub.failure = GluesyncAuthenticationError("License not valid or expired")
        login = asyncio.ensure_future(sdk.initialize())
        await asyncio.sleep(1)
        login.cancel()

    with caplog.at_level("INFO"):
        run_on_test_clock(scenario())
    assert "GluesyncAuthenticationError: License not valid or expired" in caplog.text


def test_health_check_logs_in_when_the_connection_ended_without_a_word(sdk, hub):
    """No callback came, so Chronos still has a token, which CoreHub may still accept."""
    async def scenario():
        await sdk.initialize()
        sdk.client.is_connected = False
        assert sdk.token
        health_check = CoreHubHealthCheck()
        health_check._client = MagicMock(get=AsyncMock(return_value=MagicMock(status_code=200)))
        await health_check._check_once()
        assert sdk.token == "token-2"
        assert hub.connected == [sdk.client]

    run_on_test_clock(scenario())


def test_client_that_is_connected_already_is_kept(sdk, hub):
    """An error the SDK reported cleared the token, but the connection is still there."""
    async def scenario():
        await sdk.initialize()
        await sdk._on_error(RuntimeError("frame not understood"))
        assert not sdk.token
        await sdk.initialize()
        assert sdk.token == "token-1"

    run_on_test_clock(scenario())
    assert len(hub.clients) == 1


def test_client_that_does_not_disconnect_does_not_hold_the_login(sdk, hub):
    async def scenario():
        await sdk.initialize()
        sdk.client.disconnect = asyncio.Event().wait
        await sdk.initialize(force_reconnect=True)
        assert sdk.token == "token-2"

    run_on_test_clock(scenario())


def test_shutdown_lets_the_replaced_client_finish_its_disconnection(sdk, hub):
    async def scenario():
        await sdk.initialize()
        old = sdk.client
        login = asyncio.ensure_future(_forced_login(sdk))
        await asyncio.sleep(0.05)
        assert old.is_connected
        await sdk.shutdown()
        assert not old.is_connected
        await login

    run_on_test_clock(scenario())


def test_shutdown_right_after_a_forced_login_closes_the_connection(sdk, hub):
    """The login is cancelled before its first step."""
    async def scenario():
        await sdk.initialize()
        sdk.request_login("token-1")
        await sdk.shutdown()
        assert hub.connected == []

    run_on_test_clock(scenario())


def test_disconnection_is_not_cut_short_before_websockets_drops_the_socket(sdk, hub):
    async def scenario():
        await sdk.initialize()
        old = sdk.client

        async def drops_the_socket_after_the_close_timeout():
            await asyncio.sleep(10)
            old.is_connected = False

        old.disconnect = drops_the_socket_after_the_close_timeout
        await sdk.initialize(force_reconnect=True)
        assert hub.connected == [sdk.client]
        assert sdk.token == "token-2"

    run_on_test_clock(scenario())


def test_connection_that_opens_after_the_shutdown_is_closed(sdk, hub):
    async def scenario():
        answers = hub.handshake

        async def ignores_the_cancellation():
            try:
                await asyncio.sleep(HOUR)
            except asyncio.CancelledError:
                await asyncio.sleep(5)
            return await answers()

        hub.handshake = ignores_the_cancellation
        startup = asyncio.ensure_future(sdk.initialize())
        await asyncio.sleep(1)
        await sdk.shutdown()
        await asyncio.sleep(MINUTE)
        await startup
        assert hub.tokens == 1
        assert hub.connected == []
        assert not sdk.token

    run_on_test_clock(scenario())


@pytest.mark.parametrize("failure, traces", [
    (GluesyncConnectionError("connection refused"), 0),
    (RuntimeError("a bug"), 1),
])
def test_stack_trace_of_an_unexpected_error_is_logged_once(sdk, hub, caplog, failure, traces):
    async def scenario():
        hub.failure = failure
        login = asyncio.ensure_future(sdk.initialize())
        await asyncio.sleep(10 * MINUTE)
        login.cancel()

    with caplog.at_level(logging.WARNING):
        run_on_test_clock(scenario())
    failed = [record for record in caplog.records if "Login attempt" in record.message]
    assert len(failed) > 10
    assert sum(bool(record.exc_info) for record in failed) == traces


@pytest.fixture
def home_loop():
    """The event loop of the app, running in a thread of its own."""
    loop = asyncio.new_event_loop()
    runner = threading.Thread(target=loop.run_forever, daemon=True)
    runner.start()
    yield loop
    loop.call_soon_threadsafe(loop.stop)
    runner.join(5)
    loop.close()


def test_login_asked_for_on_another_loop_runs_on_the_loop_of_the_sdk(sdk, hub, home_loop):
    """The connection dies with the loop that opened it."""
    hub.delay = 0
    asyncio.run_coroutine_threadsafe(sdk.initialize(), home_loop).result(5)
    asyncio.run(sdk.initialize(force_reconnect=True, rejected_token="token-1"))
    assert sdk.token == "token-2"
    assert sdk._login_task.get_loop() is home_loop


@pytest.fixture
def hub_client(monkeypatch, sdk):
    monkeypatch.setattr(play_pause, "gluesync_sdk_client", sdk)
    monkeypatch.setattr(CoreHubClient, "_instance", None)
    monkeypatch.setattr(CoreHubClient, "_discovered_url", None)
    return CoreHubClient()


def _answer(status):
    response = MagicMock(status_code=status, text="", content=b"{}")
    response.json.return_value = {}
    return response


def test_late_401_for_an_old_token_keeps_the_new_login(sdk, hub, hub_client, monkeypatch):
    """Another run has renewed the token while CoreHub was refusing this one."""
    hub.delay = 0
    sent = []

    def get(url, headers=None, **_):
        sent.append(headers["Authorization"])
        if len(sent) == 1:
            asyncio.run(sdk.initialize(force_reconnect=True))
            return _answer(401)
        return _answer(200)

    monkeypatch.setattr(play_pause.requests, "get", get)
    asyncio.run(sdk.initialize())
    hub_client.fetch_core_hub("/pipelines")
    assert sent == ["Bearer token-1", "Bearer token-2"]
    assert sdk.token == "token-2"


def test_401_on_the_loop_of_the_sdk_starts_a_login_without_waiting(sdk, hub, hub_client):
    async def scenario():
        await sdk.initialize()
        hub_client._reinitialize_sdk_client("token-1")
        assert not sdk.token
        await asyncio.sleep(1)
        assert sdk.token == "token-2"

    run_on_test_clock(scenario())


@pytest.mark.parametrize("refresh_on_401, error", [("True", None), ("False", "authentication_failed")])
def test_run_without_a_connection_logs_in_from_its_worker_thread(
    sdk, hub, hub_client, home_loop, monkeypatch, caplog, refresh_on_401, error
):
    """Scheduled runs work in threads, which have no event loop of their own."""
    monkeypatch.setenv("CHRONOS_SDK_TOKEN_REFRESH_ON_401", refresh_on_401)
    monkeypatch.setattr(
        play_pause.requests, "get",
        lambda url, headers=None, **_: _answer(200 if headers["Authorization"] == "Bearer token-2" else 401),
    )
    hub.delay = 0

    async def lose_connection():
        await sdk.initialize()
        client = hub.clients[-1]
        client.reconnects = False
        client.lose_connection()
        await client.reconnection

    async def login():
        # Asked for by the run on this loop, so it has begun by now
        await asyncio.wait({sdk._login_task}, timeout=5)

    asyncio.run_coroutine_threadsafe(lose_connection(), home_loop).result(5)
    assert not sdk.token
    with caplog.at_level(logging.INFO), ThreadPoolExecutor(1) as worker:
        answer = worker.submit(hub_client.fetch_core_hub, "/pipelines").result(10)
        asyncio.run_coroutine_threadsafe(login(), home_loop).result(10)
    assert answer.get("error") == error
    assert sdk.token == "token-2"
    assert sdk._login_task.get_loop() is home_loop
    assert len(hub.connected) == 1
    assert not [record for record in caplog.records if record.exc_info]


def test_run_without_the_loop_of_the_sdk_leaves_the_login_to_the_401(sdk, hub, hub_client):
    """A process that never started the SDK: there is no loop that could keep the connection."""
    assert sdk.home_loop is None
    assert hub_client._acquire_token() is None
    assert not hub.attempts


class GluesyncSSLError(GluesyncConnectionError):
    """As in the SDK, where the constructor of the client raises it for a keystore."""


@pytest.mark.parametrize("where, failure, loaded_during_the_outage", [
    ("failure", GluesyncConnectionError("connection refused"), []),
    ("failure", asyncio.TimeoutError(), []),
    # What the SDK raises when CoreHub closes the connection because of the licence
    ("failure", GluesyncConnectionError("License not valid or expired"), []),
    # The runs of the jobs then fail where somebody sees it
    ("unusable", sdk_module.GluesyncLicenseError("License file not found"), [None]),
    ("unusable", GluesyncSSLError("Security config not found"), [None]),
    ("failure", GluesyncAuthenticationError("No authentication token received after connection"), [None]),
    ("failure", RuntimeError("something else"), [None]),
], ids=lambda value: type(value).__name__)
def test_startup_loads_the_jobs_without_a_login_only_when_it_is_refused(
    sdk, hub, monkeypatch, where, failure, loaded_during_the_outage
):
    loaded = []
    monkeypatch.setattr(app_module, "gluesync_sdk_client", sdk)
    monkeypatch.setattr(app_module, "_start_health_check", lambda: None)
    monkeypatch.setattr(app_module, "_load_existing_jobs", lambda: loaded.append(sdk.token))
    monkeypatch.setattr(app_module, "_start_catchup", lambda _missed: None)
    monkeypatch.setattr(app_module, "_cleanup_stale_webhooks", AsyncMock())
    monkeypatch.setattr(app_module, "_reregister_platform_webhooks", AsyncMock())

    async def scenario():
        setattr(hub, where, failure)
        link = asyncio.ensure_future(app_module._corehub_link())
        await asyncio.sleep(HOUR)
        assert loaded == loaded_during_the_outage
        setattr(hub, where, None)
        await asyncio.sleep(MINUTE)
        await link
        # The login went on in either case, and the jobs are loaded once
        assert sdk.token == "token-1"
        assert len(loaded) == 1

    run_on_test_clock(scenario())


@pytest.mark.parametrize("missing_at_startup", [False, True])
def test_files_missing_for_a_while_are_read_again_from_the_configured_paths(sdk, hub, monkeypatch, tmp_path, missing_at_startup):
    files = {"license_file_path": tmp_path / "custom.dat", "security_config": tmp_path / "custom.json"}
    monkeypatch.setenv("SSL_ENABLED", "true")
    monkeypatch.setenv("GLUESYNC_LICENSE_FILE", str(files["license_file_path"]))
    monkeypatch.setenv("GLUESYNC_SECURITY_CONFIG", str(files["security_config"]))
    used = []

    def create(**args):
        used.append({name: args.get(name) for name in files})
        return FakeClient(hub, args["host"])

    monkeypatch.setattr(sdk_module, "GluesyncClient", create)
    configured = {name: str(path) for name, path in files.items()}

    async def scenario():
        hub.failure = GluesyncAuthenticationError("License not valid or expired")
        if not missing_at_startup:
            for path in files.values():
                path.write_text("{}")
        login = asyncio.ensure_future(_forced_login(sdk))
        await asyncio.sleep(MINUTE)
        assert (used[-1] == configured) is not missing_at_startup
        for path in files.values():
            path.unlink(missing_ok=True)
        await asyncio.sleep(MINUTE)
        assert used[-1] != configured
        for path in files.values():
            path.write_text("{}")
        hub.failure = None
        await asyncio.sleep(MINUTE)
        await login
        assert used[-1] == configured
        assert sdk.token == "token-1"

    run_on_test_clock(scenario())


def test_run_that_waits_in_vain_says_why_the_login_fails(sdk, hub):
    async def scenario():
        hub.unusable = sdk_module.GluesyncLicenseError("License file not found")
        with pytest.raises(GluesyncConnectionError, match="after 25 seconds.*License file not found"):
            await sdk.initialize(force_reconnect=True)
        # The reason is that of the last attempt, not of the first
        hub.unusable = None
        hub.failure = GluesyncConnectionError("connection refused")
        await asyncio.sleep(MINUTE)
        with pytest.raises(GluesyncConnectionError, match="after 25 seconds.*connection refused"):
            await sdk.initialize(force_reconnect=True)

    run_on_test_clock(scenario())


def test_an_sdk_reconnection_nobody_was_told_about_has_the_same_limit(sdk, hub):
    async def scenario():
        await sdk.initialize()
        silent = sdk.client
        silent.is_connected = False
        silent._reconnecting = True  # no callback came
        assert not sdk.needs_login
        await asyncio.sleep(sdk_module.SDK_RECONNECTION_PATIENCE_SECONDS + 1)
        assert sdk.needs_login
        await CoreHubHealthCheck()._check_once()
        assert sdk.client is not silent
        assert sdk.token == "token-2"
        assert hub.connected == [sdk.client]

    run_on_test_clock(scenario())


def test_health_check_that_waits_in_vain_logs_a_warning_without_a_stack_trace(sdk, hub, caplog):
    async def scenario():
        await sdk.initialize()
        hub.failure = GluesyncConnectionError("connection refused")
        await CoreHubHealthCheck()._trigger_reconnect(sdk.token)

    with caplog.at_level(logging.INFO):
        run_on_test_clock(scenario())
    [record] = [record for record in caplog.records if "health check: Not logged in" in record.getMessage()]
    assert record.levelno == logging.WARNING
    assert record.exc_info is None
    assert "connection refused" in record.getMessage()
    assert "force-reconnect failed" not in caplog.text
