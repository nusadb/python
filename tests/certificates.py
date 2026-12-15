"""Makes the certificates of the TLS tests with the ``openssl`` command, so that no private key is
kept in the repository."""

from __future__ import annotations

import shutil
import subprocess
import tempfile
import unittest
from functools import lru_cache
from pathlib import Path

_CONFIG = """
[req]
prompt = no
distinguished_name = name
[name]
CN = unused
[ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
[server]
subjectAltName = DNS:localhost
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
[client]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = clientAuth
"""


@lru_cache(maxsize=None)
def _directory() -> tempfile.TemporaryDirectory:
    """Made once for the whole run, and removed when it ends."""
    if shutil.which("openssl") is None:
        raise unittest.SkipTest("the TLS tests need the `openssl` command")
    made = tempfile.TemporaryDirectory(prefix="nusadb-python-tls-")
    data = Path(made.name)
    config = str(data / "openssl.cnf")
    (data / "openssl.cnf").write_text(_CONFIG)

    def openssl(*args: str) -> None:
        subprocess.run(["openssl", *args], cwd=made.name, check=True, capture_output=True)

    def request(key: str, name: str, *args: str) -> None:
        openssl(
            "req", "-config", config, "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
            "-nodes", "-keyout", key, "-subj", f"/CN={name}", *args,
        )

    self_signed = ("-x509", "-days", "2")
    request("localhost-key.pem", "localhost", *self_signed, "-extensions", "server", "-out", "localhost-cert.pem")
    request("client-ca-key.pem", "nusadb test client CA", *self_signed, "-extensions", "ca", "-out", "client-ca.pem")
    request("client-key.pem", "nusadb-root", "-new", "-out", "client.csr")
    openssl(
        "x509", "-req", "-in", "client.csr", "-CA", "client-ca.pem", "-CAkey", "client-ca-key.pem",
        "-set_serial", "1", "-days", "2", "-extfile", config, "-extensions", "client",
        "-out", "client-cert.pem",
    )
    return made


def directory() -> Path:
    """The directory with the server's ``localhost-cert.pem`` and ``localhost-key.pem``, and a
    client's ``client-cert.pem`` and ``client-key.pem``, signed by ``client-ca.pem``."""
    return Path(_directory().name)
