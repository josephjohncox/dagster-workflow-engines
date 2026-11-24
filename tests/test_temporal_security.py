import socket
import ssl
import subprocess
import threading
from contextlib import suppress
from pathlib import Path

import pytest
from dagster_workflow_engines.adapters import engine_identity_from_config
from dagster_workflow_engines.temporal import TemporalEngine
from dagster_workflow_engines.temporal_security import (
    TemporalSecurity,
    TemporalTls,
    security_from_mapping,
    temporal_connect_kwargs,
)
from temporalio.service import TLSConfig

SECRET = "temporal-api-key-secret"


def _openssl(cwd: Path, *args: str) -> None:
    subprocess.run(["openssl", *args], cwd=cwd, check=True, capture_output=True)


def _cert(directory: Path) -> tuple[bytes, Path, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    _openssl(
        directory,
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
        "-days",
        "2",
        "-subj",
        "/CN=temporal-test-ca",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
    )
    _openssl(
        directory,
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
        "-subj",
        "/CN=localhost",
    )
    (directory / "server.ext").write_text(
        "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n"
        "extendedKeyUsage=serverAuth\n"
    )
    _openssl(
        directory,
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-out",
        "server.pem",
        "-days",
        "2",
        "-extfile",
        "server.ext",
    )
    return (directory / "ca.pem").read_bytes(), directory / "server.pem", directory / "server.key"


def test_historical_loopback_config_stays_plaintext():
    config = {
        "backend": "temporal",
        "address": "localhost:7233",
        "namespace": "default",
        "deployment": "local",
    }
    assert engine_identity_from_config(config) == "temporal:localhost:7233/default"
    assert security_from_mapping(config) is None
    assert temporal_connect_kwargs("localhost:7233", None) == {}
    assert temporal_connect_kwargs("127.0.0.1:7233", None) == {}


def test_remote_temporal_without_credentials_fails_closed():
    with pytest.raises(ValueError, match="Remote Temporal"):
        temporal_connect_kwargs("temporal.example:7233", None)
    insecure = TemporalSecurity(allow_insecure=True)
    assert temporal_connect_kwargs("temporal.example:7233", insecure) == {}


def test_api_key_and_mtls_options_do_not_enter_identity(tmp_path):
    security = TemporalSecurity(api_key=SECRET, tls=True)
    assert SECRET not in repr(security)
    kwargs = temporal_connect_kwargs("temporal.example:7233", security)
    assert kwargs["api_key"] == SECRET
    assert kwargs["tls"] is True
    ca = tmp_path / "ca.pem"
    cert = tmp_path / "client.pem"
    key = tmp_path / "client.key"
    ca.write_bytes(b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
    cert.write_bytes(b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n")
    key.write_bytes(b"-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n")
    mapped = security_from_mapping(
        {
            "temporal_tls_ca_path": str(ca),
            "temporal_tls_cert_path": str(cert),
            "temporal_tls_key_path": str(key),
            "temporal_tls_server_name": "temporal.example",
            "temporal_api_key": SECRET,
        }
    )
    assert mapped is not None
    assert SECRET not in repr(mapped)
    options = temporal_connect_kwargs("temporal.example:7233", mapped)
    assert isinstance(options["tls"], TLSConfig)
    assert options["tls"].client_cert == cert.read_bytes()
    assert options["api_key"] == SECRET
    identity = engine_identity_from_config(
        {"backend": "temporal", "address": "temporal.example:7233", "namespace": "default"}
    )
    assert SECRET not in identity
    assert "BEGIN PRIVATE KEY" not in identity


def test_sdk_and_cli_complete_a_native_tls_handshake(tmp_path):
    binary = subprocess.run(["which", "temporal"], check=False, capture_output=True, text=True)
    if binary.returncode != 0:
        pytest.fail("temporal CLI is required to exercise native TLS")
    ca, cert, key = _cert(tmp_path)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    context.set_alpn_protocols(["h2"])
    observed: dict[str, bool] = {}

    def accept(port_ready: threading.Event, port_box: list[int]) -> None:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            sock.listen(1)
            sock.settimeout(15)
            port_box.append(sock.getsockname()[1])
            port_ready.set()
            connection, _address = sock.accept()
            try:
                with context.wrap_socket(connection, server_side=True) as tls:
                    observed["handshake"] = True
                    tls.settimeout(2)
                    with suppress(OSError):
                        tls.recv(16)
            except ssl.SSLError:
                observed["handshake"] = False

    ready = threading.Event()
    ports: list[int] = []
    thread = threading.Thread(target=accept, args=(ready, ports))
    thread.start()
    assert ready.wait(5)
    port = ports[0]
    completed = subprocess.run(
        [
            binary.stdout.strip(),
            "workflow",
            "list",
            "--address",
            f"127.0.0.1:{port}",
            "--tls",
            "--tls-ca-path",
            str(tmp_path / "ca.pem"),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=20,
    )
    thread.join(5)
    assert completed.returncode != 0
    assert observed.get("handshake") is True
    assert SECRET not in completed.stderr

    observed.clear()
    ready = threading.Event()
    ports = []
    thread = threading.Thread(target=accept, args=(ready, ports))
    thread.start()
    assert ready.wait(5)
    with pytest.raises(Exception) as caught:
        TemporalEngine(
            f"127.0.0.1:{ports[0]}",
            security=TemporalSecurity(tls=TemporalTls(server_root_ca_cert=ca)),
        )
    thread.join(5)
    assert observed.get("handshake") is True
    assert "BEGIN PRIVATE KEY" not in str(caught.value)


def test_api_key_enables_tls_and_is_redacted():
    seen = bytearray()

    def accept(port_ready: threading.Event, port_box: list[int]) -> None:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            sock.listen(1)
            sock.settimeout(15)
            port_box.append(sock.getsockname()[1])
            port_ready.set()
            connection, _address = sock.accept()
            connection.settimeout(5)
            with suppress(OSError):
                seen.extend(connection.recv(1))
            connection.close()

    ready = threading.Event()
    ports: list[int] = []
    thread = threading.Thread(target=accept, args=(ready, ports))
    thread.start()
    assert ready.wait(5)
    with pytest.raises(Exception) as caught:
        TemporalEngine(f"127.0.0.1:{ports[0]}", security=TemporalSecurity(api_key=SECRET))
    thread.join(5)
    assert seen[:1] == b"\x16"
    assert SECRET not in str(caught.value)
    assert SECRET not in repr(caught.value)


@pytest.mark.integration
@pytest.mark.temporal
def test_dev_server_plaintext_still_connects_and_tls_fails(tmp_path):
    if not __import__("os").getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    log = tmp_path / "temporal.log"
    process = subprocess.Popen(
        [
            "temporal",
            "server",
            "start-dev",
            "--headless",
            "--ip",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "error",
        ],
        stdout=log.open("w"),
        stderr=subprocess.STDOUT,
    )
    engine = None
    try:
        deadline = __import__("time").time() + 30
        last_error: Exception | None = None
        while __import__("time").time() < deadline:
            if process.poll() is not None:
                pytest.fail("temporal start-dev exited before accepting a plaintext client")
            try:
                engine = TemporalEngine(f"127.0.0.1:{port}")
                break
            except Exception as exc:
                last_error = exc
                __import__("time").sleep(0.2)
        assert engine is not None, last_error
        engine.close()
        engine = None
        with pytest.raises(Exception) as caught:
            TemporalEngine(f"127.0.0.1:{port}", security=TemporalSecurity(tls=True))
        assert caught.value.__class__ is not AssertionError
        cli = subprocess.run(
            ["temporal", "workflow", "list", "--address", f"127.0.0.1:{port}", "--tls"],
            check=False,
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert cli.returncode != 0
    finally:
        if engine is not None:
            engine.close()
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
