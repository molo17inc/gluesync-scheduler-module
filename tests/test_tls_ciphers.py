"""
Chronos' HTTPS server must accept TLS 1.2 with the AEAD suites Core Hub's HTTP client offers.

uvicorn's default cipher string is "TLSv1": the SSLv3 / TLS 1.0 suites, all CBC with SHA-1, which the
image's OpenSSL policy removes. That left TLS 1.2 without a usable suite, so Core Hub, whose Ktor CIO
client speaks TLS 1.2 only, got its connection closed before the ServerHello and every call it made to
Chronos (the MCP schedule and trigger-flow tools) failed with "Not enough data available".
"""

import datetime
import os
import runpy
import ssl
import sys
from unittest.mock import MagicMock

import pytest
import uvicorn
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from uvicorn.config import create_ssl_context

from gluesync_scheduler.core.tls import TLS_CIPHERS, uvicorn_ssl_options

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# The TLS 1.2 suites of Core Hub's client (Ktor CIO) that an RSA certificate can serve.
CORE_HUB_TLS12_SUITES = {"ECDHE-RSA-AES128-GCM-SHA256", "ECDHE-RSA-AES256-GCM-SHA384"}


@pytest.fixture
def certificate(tmp_path):
    """A self-signed RSA certificate and key, as the kit's gluesync-cert.pem and gluesync-key.pem."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "gluesync-chronos")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now).not_valid_after(now + datetime.timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    cert_file, key_file = tmp_path / "cert.pem", tmp_path / "key.pem"
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.TraditionalOpenSSL, serialization.NoEncryption()))
    return str(cert_file), str(key_file)


def tls12_suites(cert_file, key_file, ciphers):
    context = create_ssl_context(cert_file, key_file, None, ssl.PROTOCOL_TLS_SERVER, ssl.CERT_NONE, None, ciphers)
    return {c["name"] for c in context.get_ciphers() if c["protocol"] == "TLSv1.2"}


def test_uvicorn_default_ciphers_leave_core_hub_without_a_tls12_suite(certificate):
    assert not tls12_suites(*certificate, "TLSv1") & CORE_HUB_TLS12_SUITES


def test_chronos_ciphers_offer_the_tls12_suites_of_core_hub(certificate):
    assert CORE_HUB_TLS12_SUITES <= tls12_suites(*certificate, TLS_CIPHERS)


def test_uvicorn_ssl_options_pass_certificate_key_and_ciphers():
    assert uvicorn_ssl_options("c.pem", "k.pem") == {
        "ssl_certfile": "c.pem", "ssl_keyfile": "k.pem", "ssl_ciphers": TLS_CIPHERS,
    }


@pytest.fixture
def https_env(certificate, monkeypatch):
    cert_file, key_file = certificate
    monkeypatch.setenv("SSL_ENABLED", "true")
    monkeypatch.setenv("SSL_CERT_FILE", cert_file)
    monkeypatch.setenv("SSL_KEY_FILE", key_file)
    run = MagicMock()
    monkeypatch.setattr(uvicorn, "run", run)
    return run


def test_run_scheduler_starts_https_with_the_chronos_ciphers(https_env, monkeypatch):
    sys.path.insert(0, ROOT)
    try:
        import run_scheduler
    finally:
        sys.path.remove(ROOT)
    monkeypatch.setattr(run_scheduler.dr_guard, "activate", lambda: None)
    with pytest.raises(SystemExit):
        run_scheduler.main()
    assert https_env.call_args.kwargs["ssl_ciphers"] == TLS_CIPHERS


def test_main_starts_https_with_the_chronos_ciphers(https_env, monkeypatch):
    monkeypatch.setitem(sys.modules, "gluesync_scheduler.core.app", MagicMock())
    runpy.run_path(os.path.join(ROOT, "main.py"), run_name="__main__")
    assert https_env.call_args.kwargs["ssl_ciphers"] == TLS_CIPHERS
