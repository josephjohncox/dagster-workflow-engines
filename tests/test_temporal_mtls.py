"""Real Temporal RPC through a test TLS terminator, not a bare handshake.

The development server stays plaintext. The terminator only proves that the
SDK client and a worker can complete a workflow over verified TLS or mTLS, and
that bad CA, SAN, and client certificates fail before that. It does not make
`start-dev` an authorizing frontend. A presented API key is not checked.
"""

import os
import socket
import subprocess
import time
from datetime import timedelta
from pathlib import Path

import pytest
from dagster_workflow_engines.temporal import TemporalEngine
from dagster_workflow_engines.temporal_security import TemporalSecurity, TemporalTls
from temporalio import activity, workflow

from tests.tls_forward import TlsForwarder

pytestmark = [pytest.mark.integration, pytest.mark.temporal]

API_KEY = "self-hosted-api-key-is-not-checked"


@activity.defn(name="tls-echo")
async def echo(value: str) -> str:
    return "ok:" + value


@workflow.defn(name="tls-ping")
class TlsPing:
    @workflow.run
    async def run(self, value: str) -> str:
        return await workflow.execute_activity(
            echo, value, start_to_close_timeout=timedelta(seconds=20)
        )


def _openssl(directory: Path, *args: str) -> None:
    subprocess.run(["openssl", *args], cwd=directory, check=True, capture_output=True)


def _material(directory: Path) -> dict[str, Path]:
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
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        "other-ca.key",
        "-out",
        "other-ca.pem",
        "-days",
        "2",
        "-subj",
        "/CN=other-ca",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
    )
    _leaf(directory, "server", "ca", "DNS:localhost,IP:127.0.0.1", "serverAuth")
    _leaf(directory, "wrong-san", "ca", "DNS:wrong.invalid", "serverAuth")
    _leaf(directory, "client", "ca", "DNS:worker", "clientAuth")
    _leaf(directory, "foreign-client", "other-ca", "DNS:worker", "clientAuth")
    return {path.name: path for path in directory.iterdir()}


def _leaf(directory: Path, name: str, issuer: str, san: str, usage: str) -> None:
    _openssl(
        directory,
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        f"{name}.key",
        "-out",
        f"{name}.csr",
        "-subj",
        f"/CN={name}",
    )
    ext = directory / f"{name}.ext"
    ext.write_text(f"basicConstraints=CA:FALSE\nsubjectAltName={san}\nextendedKeyUsage={usage}\n")
    _openssl(
        directory,
        "x509",
        "-req",
        "-in",
        f"{name}.csr",
        "-CA",
        f"{issuer}.pem",
        "-CAkey",
        f"{issuer}.key",
        "-CAcreateserial",
        "-out",
        f"{name}.pem",
        "-days",
        "2",
        "-extfile",
        ext.name,
    )


def _free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def _wait_plain(port: int, process: subprocess.Popen) -> None:
    deadline = time.monotonic() + 30
    last: Exception | None = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            pytest.fail("temporal start-dev exited before accepting a client")
        try:
            engine = TemporalEngine(f"127.0.0.1:{port}")
        except Exception as exc:
            last = exc
            time.sleep(0.2)
            continue
        engine.close()
        return
    pytest.fail(f"plaintext Temporal client did not connect: {last}")


def _security(ca: bytes, cert: bytes | None = None, key: bytes | None = None, api_key=None):
    return TemporalSecurity(
        tls=TemporalTls(
            server_root_ca_cert=ca,
            client_cert=cert,
            client_private_key=key,
        ),
        api_key=api_key,
    )


def _run_ping(engine: TemporalEngine, workflow_id: str) -> str:
    from temporalio.worker import Worker

    async def prove(client):
        async with Worker(client, task_queue="tls-proof", workflows=[TlsPing], activities=[echo]):
            return await client.execute_workflow(
                TlsPing.run,
                "ping",
                id=workflow_id,
                task_queue="tls-proof",
                execution_timeout=timedelta(seconds=30),
            )

    return engine._run(prove(engine.client))


def _assert_tls_rejection(caught: pytest.ExceptionInfo[Exception]) -> None:
    """Negative connects must fail before a workflow, for a TLS reason."""
    text = f"{type(caught.value).__module__}.{type(caught.value).__name__} {caught.value}".lower()
    assert type(caught.value) is not AssertionError
    assert any(
        token in text
        for token in (
            "certificate",
            "tls",
            "ssl",
            "handshake",
            "unknown ca",
            "transport",
            "unavailable",
        )
    ), text
    assert API_KEY not in text
    assert "private key" not in text


def test_worker_completes_rpc_over_verified_mtls(tmp_path):
    if not os.getenv("RUN_TEMPORAL_LOCAL"):
        pytest.skip("Set RUN_TEMPORAL_LOCAL=1 to launch the mise-managed Temporal CLI")
    files = _material(tmp_path / "certs")
    port = _free_port()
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
            "--db-filename",
            str(tmp_path / "temporal.db"),
            "--log-level",
            "error",
        ],
        stdout=log.open("w"),
        stderr=subprocess.STDOUT,
    )
    forwarders = []
    engines = []
    try:
        _wait_plain(port, process)
        tls = TlsForwarder(("127.0.0.1", port), str(files["server.pem"]), str(files["server.key"]))
        mtls = TlsForwarder(
            ("127.0.0.1", port),
            str(files["server.pem"]),
            str(files["server.key"]),
            client_ca=str(files["ca.pem"]),
        )
        wrong_san = TlsForwarder(
            ("127.0.0.1", port),
            str(files["wrong-san.pem"]),
            str(files["wrong-san.key"]),
        )
        forwarders.extend((tls, mtls, wrong_san))
        ca = files["ca.pem"].read_bytes()
        other = files["other-ca.pem"].read_bytes()
        client_cert = files["client.pem"].read_bytes()
        client_key = files["client.key"].read_bytes()
        foreign_cert = files["foreign-client.pem"].read_bytes()
        foreign_key = files["foreign-client.key"].read_bytes()

        with pytest.raises(Exception) as unknown_ca:
            engines.append(
                TemporalEngine(
                    f"127.0.0.1:{mtls.port}",
                    security=_security(other, client_cert, client_key),
                )
            )
        with pytest.raises(Exception) as wrong_name:
            engines.append(TemporalEngine(f"127.0.0.1:{wrong_san.port}", security=_security(ca)))
        with pytest.raises(Exception) as missing_client:
            engines.append(TemporalEngine(f"127.0.0.1:{mtls.port}", security=_security(ca)))
        with pytest.raises(Exception) as wrong_client:
            engines.append(
                TemporalEngine(
                    f"127.0.0.1:{mtls.port}",
                    security=_security(ca, foreign_cert, foreign_key),
                )
            )
        for caught in (unknown_ca, wrong_name, missing_client, wrong_client):
            _assert_tls_rejection(caught)

        verified = TemporalEngine(
            f"127.0.0.1:{mtls.port}",
            security=_security(ca, client_cert, client_key),
        )
        engines.append(verified)
        assert _run_ping(verified, "mtls-ping") == "ok:ping"

        # Self-hosted start-dev and this terminator both ignore API keys.
        # Success here is TLS reachability, not credential acceptance.
        with_key = TemporalEngine(
            f"127.0.0.1:{tls.port}",
            security=_security(ca, api_key=API_KEY),
        )
        engines.append(with_key)
        assert _run_ping(with_key, "api-key-ignored") == "ok:ping"
        without_key = TemporalEngine(f"127.0.0.1:{tls.port}", security=_security(ca))
        engines.append(without_key)
        assert _run_ping(without_key, "no-api-key") == "ok:ping"
    finally:
        for engine in engines:
            engine.close()
        for forwarder in forwarders:
            forwarder.close()
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)
