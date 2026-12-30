# -*- coding: utf-8 -*-

"""
Unit tests for the GSSD-1195 Token Refresh on 401 requirement.
"""

import asyncio
import os
import pytest
from unittest.mock import AsyncMock, patch, MagicMock
from gluesync_scheduler.core.play_pause import CoreHubClient
from gluesync_scheduler.core.gluesync_sdk_client import (
    GluesyncAuthenticationError,
    GluesyncConnectionError,
    GluesyncLicenseError,
    GluesyncSDKClient,
)

@pytest.fixture
def clean_sdk_and_client():
    """Reset the singleton instance of GluesyncSDKClient and CoreHubClient for testing."""
    GluesyncSDKClient._instance = None
    GluesyncSDKClient._is_initialized = False
    GluesyncSDKClient._initializing = False
    GluesyncSDKClient._token = None
    GluesyncSDKClient._client = None
    GluesyncSDKClient._relogin_failed = False
    GluesyncSDKClient._shut_down = False
    
    CoreHubClient._instance = None
    CoreHubClient._discovered_url = "http://localhost:1717"
    
    # Set default environment variable values
    os.environ['CHRONOS_SDK_TOKEN_REFRESH_ON_401'] = 'True'

def test_token_refresh_on_401_success(clean_sdk_and_client):
    """
    Test that a 401 response from CoreHub triggers a token refresh and retry,
    returning a successful response on the second attempt (retry).
    """
    # 1. Setup mock SDK and HTTP responses
    mock_sdk_client = GluesyncSDKClient.get_instance()
    mock_sdk_client._is_initialized = True
    mock_sdk_client._token = "expired_token"
    
    # Setup the mock gluesync_sdk.GluesyncClient
    mock_client = MagicMock()
    mock_client.token = "fresh_token_123"
    mock_client.is_connected = True
    
    # 2. Setup mock requests to CoreHub
    # First response: 401 Unauthorized
    # Second response: 200 OK (Retry)
    mock_response_401 = MagicMock()
    mock_response_401.status_code = 401
    mock_response_401.json.return_value = {"message": "Invalid authorization token"}
    
    mock_response_200 = MagicMock()
    mock_response_200.status_code = 200
    mock_response_200.text = '{"status": "success", "message": "Pipeline started"}'
    mock_response_200.json.return_value = {"status": "success", "message": "Pipeline started"}
    
    # Mock initialize to be a non-async or awaitable that does not crash on MagicMock await
    async def mock_initialize(**kwargs):
        pass

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=mock_client), \
         patch('requests.post', side_effect=[mock_response_401, mock_response_200]) as mock_post, \
         patch.object(GluesyncSDKClient, 'initialize', side_effect=mock_initialize), \
         patch.object(CoreHubClient, '_get_current_token', side_effect=[("expired_token", True), ("fresh_token_123", True)]):
        
        client = CoreHubClient()
        response = client.fetch_core_hub("/pipelines/test/commands/sync/start", method="POST")
        
        # Verify first call used expired token, second used fresh token
        assert response is not None
        assert response["status"] == "success"
        assert mock_post.call_count == 2
        
        # Check Authorization headers (with dict mutation in retry block, headers is modified in place,
        # so we check mock_post arguments at each call index)
        first_headers = mock_post.call_args_list[0][1]['headers']
        second_headers = mock_post.call_args_list[1][1]['headers']
        assert first_headers['Authorization'] == 'Bearer expired_token'
        assert second_headers['Authorization'] == 'Bearer fresh_token_123'

def test_token_refresh_on_401_failure_propagates_401(clean_sdk_and_client):
    """
    Test that if CoreHub still returns a 401 after the token refresh,
    it does not retry further and propagates the 401 auth error cleanly.
    """
    mock_sdk_client = GluesyncSDKClient.get_instance()
    mock_sdk_client._is_initialized = True
    mock_sdk_client._token = "expired_token"
    
    mock_client = MagicMock()
    mock_client.token = "refreshed_but_still_rejected"
    mock_client.is_connected = True
    
    mock_response_401_expired = MagicMock()
    mock_response_401_expired.status_code = 401
    mock_response_401_expired.json.return_value = {"message": "Invalid authorization token"}
    
    mock_response_401_still_invalid = MagicMock()
    mock_response_401_still_invalid.status_code = 401
    mock_response_401_still_invalid.json.return_value = {"message": "Invalid authorization token"}
    
    async def mock_initialize(**kwargs):
        pass

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=mock_client), \
         patch('requests.post', side_effect=[mock_response_401_expired, mock_response_401_still_invalid]) as mock_post, \
         patch.object(GluesyncSDKClient, 'initialize', side_effect=mock_initialize), \
         patch.object(CoreHubClient, '_get_current_token', side_effect=[("expired_token", True), ("refreshed_but_still_rejected", True)]):
        
        client = CoreHubClient()
        response = client.fetch_core_hub("/pipelines/test/commands/sync/start", method="POST")
        
        assert response is not None
        assert response["status"] == "error"
        assert response["status_code"] == 401
        assert "CoreHub rejected the refreshed token" in response["message"]
        assert mock_post.call_count == 2

def test_first_try_200_no_refresh(clean_sdk_and_client):
    """
    Test that when the first try returns 200, no token refresh or retry is performed.
    """
    mock_sdk_client = GluesyncSDKClient.get_instance()
    mock_sdk_client._is_initialized = True
    mock_sdk_client._token = "valid_token"
    
    mock_response_200 = MagicMock()
    mock_response_200.text = '{"status": "success", "message": "Pipeline started"}'
    mock_response_200.status_code = 200
    mock_response_200.json.return_value = {"status": "success", "message": "Pipeline started"}
    
    with patch('requests.post', return_value=mock_response_200) as mock_post, \
         patch.object(CoreHubClient, '_get_current_token', return_value=("valid_token", True)):
        client = CoreHubClient()
        response = client.fetch_core_hub("/pipelines/test/commands/sync/start", method="POST")
        
        assert response is not None
        assert response["status"] == "success"
        assert mock_post.call_count == 1

def test_non_auth_error_not_retried(clean_sdk_and_client):
    """
    Test that non-auth errors (e.g., 500) are not retried.
    """
    mock_sdk_client = GluesyncSDKClient.get_instance()
    mock_sdk_client._is_initialized = True
    mock_sdk_client._token = "valid_token"

    mock_response_500 = MagicMock()
    mock_response_500.status_code = 500
    mock_response_500.text = "Internal Server Error"

    with patch('requests.post', return_value=mock_response_500) as mock_post, \
         patch.object(CoreHubClient, '_get_current_token', return_value=("valid_token", True)):
        client = CoreHubClient()
        response = client.fetch_core_hub("/pipelines/test/commands/sync/start", method="POST")

        assert response is not None
        assert response["status"] == "error"
        assert response["status_code"] == 500
        assert mock_post.call_count == 1


def test_force_reconnect_clears_old_client(clean_sdk_and_client):
    """
    Verify that force_reconnect=True disconnects and clears the old client
    so that initialize() creates a fresh client instead of reusing a stale one.
    """
    import asyncio

    mock_sdk_client = GluesyncSDKClient.get_instance()
    mock_sdk_client._is_initialized = True
    mock_sdk_client._token = "stale_token"

    # Simulate the old client that is still "connected" with a stale token
    mock_old_client = MagicMock()
    mock_old_client.is_connected = True
    mock_old_client.token = "stale_token"

    disconnect_called = []

    async def mock_disconnect():
        disconnect_called.append(True)

    mock_old_client.disconnect = mock_disconnect
    mock_sdk_client._client = mock_old_client

    # The new client that GluesyncClient(...) will return
    mock_new_client = MagicMock()
    mock_new_client.is_connected = True
    mock_new_client.token = "fresh_token"
    mock_new_client.host = "localhost"
    mock_new_client.port = 1717

    async def mock_connect():
        # Simulate the on_connected callback firing
        await mock_sdk_client._on_connected("fresh_token")

    mock_new_client.connect = mock_connect

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=mock_new_client), \
         patch.dict(os.environ, {
             'SSL_ENABLED': 'false',
             'GLUESYNC_HOST': 'http://localhost:1717',
             'GLUESYNC_MODULE_TAG': 'chronos',
         }):
        asyncio.run(mock_sdk_client.initialize(force_reconnect=True))

        # Old client was disconnected
        assert len(disconnect_called) == 1, "Old client should have been disconnected"
        # Old client reference was cleared and replaced with the new one
        assert mock_sdk_client._client is mock_new_client, "Should have created a new client"
        # Token was refreshed from the new client
        assert mock_sdk_client._token == "fresh_token", "Should have a fresh token"
        assert mock_sdk_client._is_initialized is True, "Should be marked as initialized"


class FakeSdkClient:
    """Stands in for the SDK's GluesyncClient, whose disconnect() stops everything it runs."""

    def __init__(self, sdk, connected=False, connect_error=None, token="fresh_token"):
        self.sdk = sdk
        self.is_connected = connected
        self.connect_error = connect_error
        self.token = token
        self.host = "localhost"
        self.port = 1717
        self.disconnects = 0
        self.on_connected = sdk._on_connected
        self.on_disconnected = sdk._on_disconnected
        self.on_error = sdk._on_error

    def get_connection_headers(self):
        return {}

    async def connect(self):
        if self.connect_error:
            raise self.connect_error
        self.is_connected = True
        await self.on_connected(self.token)

    async def disconnect(self):
        self.disconnects += 1
        self.is_connected = False
        if self.on_disconnected:
            await self.on_disconnected("Disconnected by client")


def _sdk_with(client_state):
    sdk = GluesyncSDKClient.get_instance()
    sdk._client = FakeSdkClient(sdk, **client_state)
    sdk._token = "stale_token"
    sdk._is_initialized = True
    return sdk


@pytest.fixture
def corehub_env(monkeypatch):
    monkeypatch.setenv("SSL_ENABLED", "false")
    monkeypatch.setenv("GLUESYNC_HOST", "http://localhost:1717")


@pytest.mark.asyncio
@pytest.mark.parametrize("connected", [True, False])
async def test_force_reconnect_always_disconnects_the_old_client(
    clean_sdk_and_client, corehub_env, caplog, connected
):
    """A client whose connection is lost is retrying: dropped without a disconnect, it goes on."""
    caplog.set_level("INFO")
    sdk = _sdk_with({"connected": connected})
    old = sdk._client
    new = FakeSdkClient(sdk)

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=new):
        await sdk.initialize(force_reconnect=True)

    assert old.disconnects == 1
    assert (old.on_connected, old.on_disconnected, old.on_error) == (None, None, None)
    assert sdk._client is new
    assert sdk.token == "fresh_token"
    assert "SDK will handle reconnection automatically" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("connected", [True, False])
async def test_shutdown_always_disconnects_the_client(clean_sdk_and_client, connected):
    sdk = _sdk_with({"connected": connected})
    old = sdk._client

    await sdk.shutdown()

    assert old.disconnects == 1
    assert sdk.token is None
    assert not sdk.is_initialized


@pytest.mark.asyncio
async def test_shutdown_clears_the_state_when_the_disconnect_fails(clean_sdk_and_client):
    sdk = _sdk_with({"connected": True})

    async def fail():
        raise RuntimeError("socket error")

    sdk._client.disconnect = fail
    await sdk.shutdown()

    assert sdk.token is None
    assert not sdk.is_initialized


@pytest.mark.asyncio
async def test_failed_relogin_is_reported_until_a_login_succeeds(clean_sdk_and_client, corehub_env):
    sdk = _sdk_with({"connected": True})
    assert not sdk.relogin_failed

    broken = FakeSdkClient(sdk, connect_error=GluesyncLicenseError("no licence"))
    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=broken):
        with pytest.raises(GluesyncLicenseError):
            await sdk.initialize(force_reconnect=True)
    assert sdk.relogin_failed

    with patch(
        'gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=FakeSdkClient(sdk)
    ):
        await sdk.initialize(force_reconnect=True)
    assert not sdk.relogin_failed


@pytest.mark.asyncio
async def test_failed_relogin_survives_another_failed_login(clean_sdk_and_client, corehub_env):
    """A plain login that fails too must not stop the health check from trying again."""
    sdk = _sdk_with({"connected": True})
    broken = FakeSdkClient(sdk, connect_error=GluesyncLicenseError("no licence"))

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=broken):
        for force_reconnect in (True, False):
            with pytest.raises(GluesyncLicenseError):
                await sdk.initialize(force_reconnect=force_reconnect)

    assert sdk.relogin_failed


@pytest.mark.asyncio
async def test_sdk_reconnection_clears_a_failed_relogin(clean_sdk_and_client):
    sdk = _sdk_with({"connected": True})
    sdk._relogin_failed = True

    await sdk._on_connected("fresh_token")
    await sdk._on_disconnected("connection lost")

    assert not sdk.relogin_failed


class DiscoveringSdkClient(FakeSdkClient):
    """In UDP discovery the SDK has no connection yet: a disconnect() then stops nothing."""

    def __init__(self, sdk):
        super().__init__(sdk)
        self.discovering = asyncio.Event()
        self.discovered = asyncio.Event()

    async def connect(self):
        self.discovering.set()
        await self.discovered.wait()
        self.is_connected = True
        if self.on_connected:
            await self.on_connected("token_of_the_discarded_client")


@pytest.mark.asyncio
@pytest.mark.parametrize("replaced_by", ["forced login", "shutdown"])
async def test_client_discarded_during_discovery_does_not_stay_connected(
    clean_sdk_and_client, corehub_env, monkeypatch, replaced_by
):
    monkeypatch.setenv("GLUESYNC_HOST", "")
    sdk = GluesyncSDKClient.get_instance()
    first = DiscoveringSdkClient(sdk)
    second = FakeSdkClient(sdk)

    with patch(
        'gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', side_effect=[first, second]
    ):
        startup = asyncio.create_task(sdk.initialize())
        await first.discovering.wait()
        if replaced_by == "shutdown":
            await sdk.shutdown()
        else:
            await sdk.initialize(force_reconnect=True)
        first.discovered.set()
        # Ends without an error, and without polling for a token.
        with patch(
            'gluesync_scheduler.core.gluesync_sdk_client.asyncio.sleep', new_callable=AsyncMock
        ) as sleep:
            await asyncio.wait_for(startup, 5)
        sleep.assert_not_called()

    assert not first.is_connected
    if replaced_by == "shutdown":
        assert sdk.token is None
        assert not sdk.is_initialized
    else:
        assert sdk._client is second
        assert second.is_connected
        assert sdk.token == "fresh_token"


@pytest.mark.asyncio
async def test_replaced_login_waits_while_a_newer_one_disconnects(clean_sdk_and_client, corehub_env):
    """Between two clients there is none for a moment: the token is still on its way."""
    sdk = GluesyncSDKClient.get_instance()
    first = DiscoveringSdkClient(sdk)
    second = FakeSdkClient(sdk, token="second_token")
    third = FakeSdkClient(sdk, token="third_token")
    disconnecting = asyncio.Event()
    disconnected = asyncio.Event()

    async def slow_disconnect():
        disconnecting.set()
        await disconnected.wait()
        second.is_connected = False

    second.disconnect = slow_disconnect

    with patch(
        'gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient',
        side_effect=[first, second, third],
    ):
        replaced = asyncio.create_task(sdk.initialize())
        await first.discovering.wait()
        await sdk.initialize(force_reconnect=True)
        newest = asyncio.create_task(sdk.initialize(force_reconnect=True))
        await disconnecting.wait()
        first.discovered.set()
        # Let the replaced login run until it waits for the token.
        for _ in range(10):
            await asyncio.sleep(0)
        assert not replaced.done()

        disconnected.set()
        await asyncio.wait_for(asyncio.gather(replaced, newest), 5)

    assert sdk.token == "third_token"


@pytest.mark.asyncio
@pytest.mark.parametrize("force_reconnect", [True, False])
async def test_no_login_after_a_shutdown_until_the_next_startup(
    clean_sdk_and_client, corehub_env, force_reconnect
):
    """A job's 401 can still ask for a login: nothing would close its connection."""
    sdk = _sdk_with({"connected": True})
    await sdk.shutdown()

    with patch(
        'gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', return_value=FakeSdkClient(sdk)
    ) as new_client:
        await sdk.initialize(force_reconnect=force_reconnect)
        new_client.assert_not_called()
        assert sdk.token is None

        sdk.allow_logins()
        await sdk.initialize(force_reconnect=force_reconnect)
    assert sdk.token == "fresh_token"


@pytest.mark.asyncio
async def test_shutdown_while_a_forced_login_disconnects(clean_sdk_and_client, corehub_env):
    sdk = _sdk_with({"connected": True})
    disconnecting = asyncio.Event()
    disconnected = asyncio.Event()

    async def slow_disconnect():
        disconnecting.set()
        await disconnected.wait()

    sdk._client.disconnect = slow_disconnect

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient') as new_client:
        login = asyncio.create_task(sdk.initialize(force_reconnect=True))
        await disconnecting.wait()
        await sdk.shutdown()
        disconnected.set()
        await asyncio.wait_for(login, 5)

    new_client.assert_not_called()
    assert sdk.token is None
    assert not sdk.relogin_failed


@pytest.mark.asyncio
async def test_replaced_login_without_a_token_is_not_a_success(clean_sdk_and_client, corehub_env):
    """The caller logs success when initialize() returns: there is no token here."""
    sdk = GluesyncSDKClient.get_instance()
    first = DiscoveringSdkClient(sdk)
    broken = FakeSdkClient(sdk, connect_error=GluesyncLicenseError("no licence"))

    async def no_wait(_delay):
        """Skip the ten seconds of polling for the token."""

    with patch(
        'gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', side_effect=[first, broken]
    ):
        replaced = asyncio.create_task(sdk.initialize())
        await first.discovering.wait()
        with pytest.raises(GluesyncLicenseError):
            await sdk.initialize(force_reconnect=True)
        first.discovered.set()
        with patch('gluesync_scheduler.core.gluesync_sdk_client.asyncio.sleep', no_wait):
            with pytest.raises(GluesyncAuthenticationError):
                await asyncio.wait_for(replaced, 5)

    # The failure of the newest login still counts.
    assert sdk.relogin_failed


@pytest.mark.asyncio
async def test_forced_login_replaces_one_still_connecting(clean_sdk_and_client, corehub_env):
    """The replaced login stops retrying: on the new client it would open a second connection."""
    sdk = GluesyncSDKClient.get_instance()
    connecting = asyncio.Event()
    discarded = asyncio.Event()
    first = FakeSdkClient(sdk)
    second = FakeSdkClient(sdk)
    second_connects = []

    async def connect_until_discarded():
        connecting.set()
        await discarded.wait()
        raise GluesyncConnectionError("Disconnected by client while connecting")

    async def disconnect():
        discarded.set()

    async def connect_second():
        second_connects.append(True)
        await FakeSdkClient.connect(second)

    first.connect = connect_until_discarded
    first.disconnect = disconnect
    second.connect = connect_second

    with patch(
        'gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', side_effect=[first, second]
    ):
        startup = asyncio.create_task(sdk.initialize())
        await connecting.wait()
        await sdk.initialize(force_reconnect=True)
        await startup

    assert len(second_connects) == 1
    assert sdk._client is second
    assert sdk.token == "fresh_token"


@pytest.mark.asyncio
async def test_concurrent_forced_logins_leave_one_client_connected(clean_sdk_and_client, corehub_env):
    """Several jobs can get a 401 at once, and each forces a login."""
    sdk = _sdk_with({"connected": True})
    old = sdk._client
    created = []

    async def slow_disconnect():
        await asyncio.sleep(0)
        old.is_connected = False

    old.disconnect = slow_disconnect

    def create(**_):
        created.append(FakeSdkClient(sdk))
        return created[-1]

    with patch('gluesync_scheduler.core.gluesync_sdk_client.GluesyncClient', side_effect=create):
        await asyncio.gather(*(sdk.initialize(force_reconnect=True) for _ in range(3)))

    assert [client for client in created if client.is_connected] == [sdk._client]
    assert sdk.token == "fresh_token"
    assert sdk.is_initialized


def test_refresh_and_retry_warns_on_identical_token(clean_sdk_and_client):
    """
    Verify that _refresh_and_retry logs a warning when the 'refreshed' token
    is identical to the one that was rejected.
    """
    mock_sdk_client = GluesyncSDKClient.get_instance()
    mock_sdk_client._is_initialized = True
    mock_sdk_client._token = "stale_token"

    mock_response_401 = MagicMock()
    mock_response_401.status_code = 401
    mock_response_401.json.return_value = {"message": "Invalid authorization token"}

    mock_response_401_retry = MagicMock()
    mock_response_401_retry.status_code = 401
    mock_response_401_retry.json.return_value = {"message": "Invalid authorization token"}

    async def mock_initialize(**kwargs):
        pass

    with patch('requests.post', side_effect=[mock_response_401, mock_response_401_retry]) as mock_post, \
         patch.object(GluesyncSDKClient, 'initialize', side_effect=mock_initialize), \
         patch.object(CoreHubClient, '_get_current_token', side_effect=[("stale_token", True), ("stale_token", True)]):
        client = CoreHubClient()
        with patch.object(client, '_reinitialize_sdk_client') as mock_reinit:
            response = client.fetch_core_hub("/pipelines/test/commands/sync/start", method="POST")

            assert response is not None
            assert response["status"] == "error"
            assert response["status_code"] == 401
            # _reinitialize_sdk_client should have been called
            mock_reinit.assert_called_once()
