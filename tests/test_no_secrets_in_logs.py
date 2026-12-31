"""Secrets that must not reach the logs, whatever the level.

Covered: the sign-in token in the Core Hub calls and in the SDK handshake (with the licence), the
values bound to a failed SQL statement, and the SDK's keystore loading. Every secret below is made
up. A fragment counts as a leak too: the start and the end of a token are checked next to the
whole value.
"""

import importlib.util
import logging
from unittest.mock import MagicMock

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from websockets.client import ClientProtocol
from websockets.frames import Frame, Opcode
from websockets.protocol import State
from websockets.uri import parse_uri

from gluesync_scheduler.core import play_pause
from gluesync_scheduler.core.play_pause import CoreHubClient

TOKEN = "made-up-header-0123456789.made-up-payload-abcdefghij.made-up-signature-KLMNOPQRST"
NEW_TOKEN = "another-header-9876543210.another-payload-jihgfedcba.another-signature-TSRQPONMLK"


def _assert_not_leaked(secret: str, output: str) -> None:
    for part in (secret, secret[:20], secret[-10:]):
        assert part not in output


def _response(status_code: int) -> MagicMock:
    response = MagicMock(status_code=status_code, text="{}")
    response.json.return_value = {}
    return response


@pytest.fixture
def sdk(monkeypatch):
    """A connected SDK client that holds TOKEN, and a CoreHubClient that starts afresh."""
    client = MagicMock(is_initialized=True, token=TOKEN, corehub_url="http://core-hub.test:1717")
    monkeypatch.setattr(play_pause, "gluesync_sdk_client", client)
    monkeypatch.setattr(CoreHubClient, "_instance", None)
    monkeypatch.setattr(CoreHubClient, "_discovered_url", None)
    monkeypatch.setenv("DEBUG", "true")
    return client


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
def test_core_hub_call_does_not_log_the_token(sdk, monkeypatch, caplog, level):
    get = MagicMock(return_value=_response(200))
    monkeypatch.setattr(play_pause.requests, "get", get)

    with caplog.at_level(level):
        CoreHubClient().fetch_core_hub("/pipelines")

    assert get.call_args.kwargs["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert "Token retrieval result: SUCCESS (from SDK)" in caplog.text
    _assert_not_leaked(TOKEN, caplog.text)


def test_debug_request_logs_the_headers_without_the_token(sdk, monkeypatch, caplog):
    monkeypatch.setattr(play_pause.requests, "get", MagicMock(return_value=_response(200)))

    with caplog.at_level(logging.DEBUG):
        CoreHubClient().fetch_core_hub("/pipelines")

    headers_line = next(m for m in caplog.messages if m.startswith("Headers: "))
    assert "application/json" in headers_line
    assert "'Authorization': '<redacted>'" in headers_line


@pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
def test_token_refresh_after_401_logs_neither_token(sdk, monkeypatch, caplog, level):
    get = MagicMock(side_effect=[_response(401), _response(200)])
    monkeypatch.setattr(play_pause.requests, "get", get)
    monkeypatch.setenv("CHRONOS_SDK_TOKEN_REFRESH_ON_401", "true")
    monkeypatch.setattr(
        CoreHubClient, "_reinitialize_sdk_client", staticmethod(lambda _rejected: setattr(sdk, "token", NEW_TOKEN))
    )

    with caplog.at_level(level):
        CoreHubClient().fetch_core_hub("/pipelines")

    assert get.call_args.kwargs["headers"]["Authorization"] == f"Bearer {NEW_TOKEN}"
    _assert_not_leaked(TOKEN, caplog.text)
    _assert_not_leaked(NEW_TOKEN, caplog.text)


def test_websocket_handshake_is_not_logged_at_debug(caplog):
    """The SDK signs in over a WebSocket: licence in a request header, token in the first frame."""
    licence = "made-up-licence-0123456789-abcdefghij"
    with caplog.at_level(logging.DEBUG):
        uri = parse_uri("ws://core-hub.test:1717/")
        opening = ClientProtocol(uri)
        request = opening.connect()
        request.headers["Module-License"] = licence
        opening.send_request(request)
        ClientProtocol(uri, state=State.OPEN).receive_data(Frame(Opcode.TEXT, TOKEN.encode()).serialize(mask=False))

    _assert_not_leaked(licence, caplog.text)
    _assert_not_leaked(TOKEN, caplog.text)


def test_sdk_keystore_loading_logs_only_its_warnings(caplog):
    """The SDK is a stub in the tests, so this writes to its logger as the SDK does."""
    sdk_logger = logging.getLogger("gluesync_sdk.utils")
    with caplog.at_level(logging.DEBUG):
        sdk_logger.info("keystore opened with made-up-password")
        sdk_logger.warning("keystore not readable")

    assert caplog.messages == ["keystore not readable"]


def test_database_error_does_not_carry_the_bound_values(tmp_path, monkeypatch):
    """A failed INSERT of a trigger flow is logged with its error, and the flow holds a token.

    database.py builds its engine when it is imported: a private copy of the module gets one on a
    temporary file, and the module the other tests share stays as it is.
    """
    monkeypatch.setenv("DB_URL", f"sqlite:///{tmp_path / 'scheduler.db'}")
    spec = importlib.util.find_spec("gluesync_scheduler.db.database")
    database = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(database)

    with database.engine.connect() as connection, pytest.raises(OperationalError) as error:
        connection.execute(text("INSERT INTO no_such_table VALUES (:token)"), {"token": TOKEN})
    database.engine.dispose()

    assert (tmp_path / "scheduler.db").exists()
    _assert_not_leaked(TOKEN, str(error.value))
