"""
TLS settings of Chronos' HTTPS server.

uvicorn's default cipher string, "TLSv1", selects the SSLv3 / TLS 1.0 suites: CBC with SHA-1, which the
image's OpenSSL policy removes. TLS 1.2 was then left without a usable suite and only TLS 1.3 worked, so
clients that speak TLS 1.2 only, Core Hub's HTTP client among them, had their connection closed during
the handshake. These suites are the ECDHE AEAD ones every current client offers; TLS 1.3 suites are
configured separately by OpenSSL and stay as they are.
"""

TLS_CIPHERS = "ECDHE+AESGCM:ECDHE+CHACHA20:!aNULL"


def uvicorn_ssl_options(cert_file, key_file):
    """The uvicorn.run arguments that serve HTTPS with cert_file and key_file."""
    return {"ssl_certfile": cert_file, "ssl_keyfile": key_file, "ssl_ciphers": TLS_CIPHERS}
