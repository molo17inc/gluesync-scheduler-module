"""A user's SQL and AI agent input reach the logs only truncated, passwords not at all.

What is sent to the internal API and to Core Hub stays whole: only the logged copy is cut.
"""

import asyncio
import contextlib
import importlib.util
import logging
import os
import runpy
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.exc import NoInspectionAvailable

import run_scheduler
from gluesync_scheduler.core import app, play_pause
from gluesync_scheduler.core.gluesync_sdk_client import GluesyncSDKClient
from gluesync_scheduler.core.play_pause import CoreHubClient
from gluesync_scheduler.db.migrate import MIGRATIONS
from gluesync_scheduler.db.url import db_url_for_logs
from gluesync_scheduler.models.models import ScheduledJob, TaskType
from gluesync_scheduler.services import job_service
from gluesync_scheduler.services.job_service import JobService

TAIL = "made-up-end-of-the-text"
LONG_SQL = "SELECT 1 /* " + "x" * 300 + " */ -- " + TAIL
LONG_TEXT = "Summarize " + "y" * 300 + TAIL
MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
DB_PASSWORD = "made-up-db-password"
NOT_SHOWN = '<database URL not shown: it has an "@" that is not encoded>'
DB_URL_WITH_PASSWORD = f"postgresql://chronos:{DB_PASSWORD}@db.test/chronos?password={DB_PASSWORD}"
MIGRATIONS_WITH_DB_URL = [
    name for name, _ in MIGRATIONS
    if "\nDB_URL = " in (MIGRATIONS_DIR / f"{name}.py").read_text(encoding="utf-8")
]


def _query_studio_job() -> ScheduledJob:
    return ScheduledJob(
        id=1, name="query", cron_job_identifier="job-query", task_type=TaskType.QUERY_STUDIO,
        pipeline_id="p1", agent_id="agent-1", query_sql=LONG_SQL, query_read_only=True,
    )


def _ai_agent_job() -> ScheduledJob:
    return ScheduledJob(
        id=2, name="agent", cron_job_identifier="job-agent", task_type=TaskType.AI_AGENT_RUN,
        agent_alias="reporter", prompt_template=LONG_TEXT, agent_input=f'{{"question": "{LONG_TEXT}"}}',
    )


JOBS = pytest.mark.parametrize(
    "job, field, start",
    [(_query_studio_job(), "query_sql", "SELECT 1"), (_ai_agent_job(), "prompt_template", "Summarize")],
    ids=["query_studio", "ai_agent_run"],
)


@pytest.fixture
def job_runner(monkeypatch):
    """The runner sets DATA_DIR when it is loaded: loaded here, the value is put back after the test."""
    monkeypatch.setenv("DATA_DIR", os.environ.get("DATA_DIR", "./data"))
    from gluesync_scheduler.cli import job_runner as runner
    return runner


def _payload_line(caplog) -> str:
    return next(m for m in caplog.messages if m.startswith("JSON Payload: "))


@JOBS
def test_scheduled_job_logs_a_truncated_payload_and_sends_it_whole(monkeypatch, caplog, job, field, start):
    send = MagicMock(return_value=MagicMock(status_code=200, text="{}", headers={}))
    monkeypatch.setattr(job_service.requests, "request", send)

    with caplog.at_level(logging.DEBUG):
        JobService(MagicMock())._execute_job_logic(job)

    assert start in _payload_line(caplog)
    assert TAIL not in caplog.text
    assert send.call_args.kwargs["json"][field].endswith(TAIL)


@JOBS
def test_command_line_job_logs_a_truncated_payload_and_sends_it_whole(
    monkeypatch, caplog, job_runner, job, field, start
):
    send = MagicMock(return_value=MagicMock(status_code=200, text="{}"))
    monkeypatch.setattr(job_runner.requests, "post", send)

    with caplog.at_level(logging.DEBUG):
        assert job_runner.execute_job(job)

    assert start in _payload_line(caplog)
    assert TAIL not in caplog.text
    assert send.call_args.kwargs["json"][field].endswith(TAIL)


@pytest.mark.parametrize(
    "body, start",
    [
        ({"sql": LONG_SQL, "options": {"readOnly": True}}, "SELECT 1"),
        ({"input": {"prompt": LONG_TEXT, "source": "chronos"}, "agentVersion": 3}, "Summarize"),
        # Many short values are as long as one long value.
        ({"input": {**{f"key{i}": "short" for i in range(100)}, "last": TAIL}}, "short"),
    ],
    ids=["sql", "agent_input", "agent_input_of_short_values"],
)
def test_debug_request_logs_a_truncated_body_and_sends_it_whole(monkeypatch, caplog, body, start):
    monkeypatch.setenv("DEBUG", "true")
    monkeypatch.setattr(
        play_pause, "gluesync_sdk_client",
        MagicMock(is_initialized=True, token="made-up-token", corehub_url="http://core-hub.test:1717"),
    )
    monkeypatch.setattr(CoreHubClient, "_instance", None)
    monkeypatch.setattr(CoreHubClient, "_discovered_url", None)
    response = MagicMock(status_code=200, text="{}")
    response.json.return_value = {}
    post = MagicMock(return_value=response)
    monkeypatch.setattr(play_pause.requests, "post", post)

    with caplog.at_level(logging.DEBUG):
        CoreHubClient().fetch_core_hub("/some/route", method="POST", body=body)

    assert start in next(m for m in caplog.messages if m.startswith("Body: "))
    assert TAIL not in caplog.text
    assert TAIL in str(post.call_args.kwargs["json"])


def test_debug_request_logs_other_bodies_whole(monkeypatch, caplog):
    monkeypatch.setenv("DEBUG", "true")
    body = {"entityIds": [f"entity-{i}" for i in range(100)]}

    with caplog.at_level(logging.DEBUG):
        CoreHubClient._log_debug_request("http://core-hub.test", "POST", {}, body, None)
        CoreHubClient._log_debug_request("http://core-hub.test", "GET", {}, None, None)

    assert f"Body: {body}" in caplog.messages
    assert "Body: None" in caplog.messages


def test_keystore_password_length_is_not_printed(monkeypatch, tmp_path, capsys):
    keystore = tmp_path / "keystore.p12"
    keystore.write_bytes(b"not a keystore")
    monkeypatch.setenv("SSL_P12_PATH", str(keystore))
    monkeypatch.setenv("SSL_CERT_PASSWORD", "made-up-password")
    monkeypatch.setenv("SSL_KEY_PASSWORD", "made-up-key-password")

    assert run_scheduler.extract_from_pkcs12() == (None, None)

    output = capsys.readouterr().out
    assert str(keystore) in output
    assert "*" not in output
    assert "made-up" not in output


def test_sign_in_logs_neither_the_token_nor_its_length(caplog):
    token = "t" * 4321
    with caplog.at_level(logging.DEBUG):
        asyncio.run(GluesyncSDKClient()._on_connected(token))

    assert "Token received" in caplog.text
    assert "4321" not in caplog.text
    assert "ttt" not in caplog.text


def test_server_hides_the_database_password(monkeypatch, caplog):
    monkeypatch.setattr("gluesync_scheduler.db.migrate.prepare_database", lambda: None)
    with caplog.at_level(logging.DEBUG):
        app._init_database(DB_URL_WITH_PASSWORD)
        app._log_configuration(DB_URL_WITH_PASSWORD)

    assert caplog.text.count("db.test/chronos") == 2
    assert DB_PASSWORD not in caplog.text


def test_command_line_runner_hides_the_database_password(monkeypatch, capsys, job_runner):
    """The runner prints the URL when it is loaded; the engine is the one the tests already opened."""
    monkeypatch.setenv("DB_URL", DB_URL_WITH_PASSWORD)

    runpy.run_path(job_runner.__file__, run_name="job_runner_under_test")

    output = capsys.readouterr().out
    assert "Database schema initialized at postgresql://chronos:***@db.test/chronos" in output
    assert DB_PASSWORD not in output


@pytest.mark.parametrize("module_name", MIGRATIONS_WITH_DB_URL)
def test_migration_hides_the_database_password(monkeypatch, caplog, module_name):
    """Run as a script, a migration logs the URL when it loads, in main() and before it alters."""
    monkeypatch.setenv("DB_URL", DB_URL_WITH_PASSWORD)
    monkeypatch.setattr("sys.argv", [module_name])
    # No database behind this engine: the migration stops at its first query.
    engine = MagicMock(url=make_url(DB_URL_WITH_PASSWORD))
    engine.connect.side_effect = RuntimeError("no database")
    monkeypatch.setattr("sqlalchemy.create_engine", lambda *args, **kwargs: engine)
    spec = importlib.util.spec_from_file_location(module_name, MIGRATIONS_DIR / f"{module_name}.py")
    module = importlib.util.module_from_spec(spec)

    with caplog.at_level(logging.DEBUG):
        spec.loader.exec_module(module)
        with contextlib.suppress(SystemExit, NoInspectionAvailable):
            module.main()

    assert "Using DB_URL: postgresql://chronos:***@db.test/chronos" in caplog.text
    if module_name != "migrate_add_settings_table":  # the only one whose main() does not log the URL
        assert "Running migration with database: postgresql://chronos:***@db.test/chronos" in caplog.text
    assert DB_PASSWORD not in caplog.text


@pytest.mark.parametrize(
    "url, logged",
    [
        ("sqlite:////app/data/scheduler.db", "sqlite:////app/data/scheduler.db"),
        ("sqlite:///C:/app/data/scheduler.db", "sqlite:///C:/app/data/scheduler.db"),
        (DB_URL_WITH_PASSWORD, "postgresql://chronos:***@db.test/chronos (query hidden)"),
        ("postgresql://db.test/chronos", "postgresql://db.test/chronos"),
        ("postgresql://chronos@db.test/chronos", "postgresql://chronos@db.test/chronos"),
        ("sqlite:////home/me@work/scheduler.db", "sqlite:////home/me@work/scheduler.db"),
        # An "@" that is not encoded ends the password early: its rest is read as host, database or query.
        ("postgresql://chronos:p@ssw0rd@db.test/chronos", NOT_SHOWN),
        ("postgresql://chronos:a@b/c:d@db.test/chronos", NOT_SHOWN),
        ("postgresql://chronos:a@/b@db.test/chronos", NOT_SHOWN),
        ("postgresql://chronos:a@b?c@db.test/chronos", NOT_SHOWN),
        # A "/" in the user name, or one too many before it: the whole password is read as database.
        ("postgresql://team/chronos:pw@db.test/chronos", NOT_SHOWN),
        ("postgresql:///chronos:pw@db.test/chronos", NOT_SHOWN),
        ("sqlite+pysqlcipher:///:pw@/data/scheduler.db", NOT_SHOWN),
        ("sqlite+pysqlcipher://:pw@/data/scheduler.db", "sqlite+pysqlcipher://:***@/data/scheduler.db"),
        (f"not a url {DB_PASSWORD}", "<unreadable database URL>"),
        (f"postgresql://chronos:{DB_PASSWORD}@db.test:port/chronos", "<unreadable database URL>"),
    ],
)
def test_db_url_for_logs(url, logged):
    assert db_url_for_logs(url) == logged
