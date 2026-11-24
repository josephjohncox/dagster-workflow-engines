import subprocess
from pathlib import Path

import pyarrow as pa
import pyarrow.flight as flight
import pytest
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.database import Database
from workflow_ipc.flight import MessageClient, MessageServer, Receipt
from workflow_ipc.mailbox import Mailbox
from workflow_ipc.messages import Envelope
from workflow_ipc.security import FlightClientSecurity, FlightServerSecurity
from workflow_ipc.transfer import ArtifactClient, ArtifactServer

pytestmark = pytest.mark.flight

TOKEN = "flight-bearer-token"


def _openssl(cwd: Path, *args: str) -> None:
    subprocess.run(["openssl", *args], cwd=cwd, check=True, capture_output=True)


def _ca(directory: Path, name: str) -> tuple[bytes, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    _openssl(
        directory,
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        f"{name}.key",
        "-out",
        f"{name}.pem",
        "-days",
        "2",
        "-subj",
        f"/CN={name}",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
    )
    return (directory / f"{name}.pem").read_bytes(), directory / f"{name}.key"


def _issue(
    directory: Path, name: str, ca_pem: Path, ca_key: Path, ext: str
) -> tuple[bytes, str, str]:
    ext_path = directory / f"{name}.ext"
    ext_path.write_text(ext)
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
    _openssl(
        directory,
        "x509",
        "-req",
        "-in",
        f"{name}.csr",
        "-CA",
        str(ca_pem),
        "-CAkey",
        str(ca_key),
        "-CAcreateserial",
        "-out",
        f"{name}.pem",
        "-days",
        "2",
        "-extfile",
        ext_path.name,
    )
    certificate = (directory / f"{name}.pem").read_bytes()
    key = (directory / f"{name}.key").read_text()
    return certificate, (directory / f"{name}.pem").read_text(), key


def _server_material(directory: Path, san: str, name: str = "server"):
    ca, ca_key = _ca(directory, "ca")
    certificate, _text, key = _issue(
        directory,
        name,
        directory / "ca.pem",
        ca_key,
        f"basicConstraints=CA:FALSE\nsubjectAltName={san}\nextendedKeyUsage=serverAuth\n",
    )
    return ca, certificate, key.encode()


def _assert_unauthenticated(call) -> None:
    with pytest.raises((flight.FlightUnauthenticatedError, OSError)) as caught:
        call()
    assert "unauthenticated" in str(caught.value).lower()
    assert TOKEN not in str(caught.value)


@pytest.fixture
def inbox(tmp_path):
    return Mailbox(Database(f"sqlite:///{tmp_path}/messages.db"), "secure")


def test_loopback_plaintext_flight_remains_open(inbox):
    server = MessageServer(inbox=inbox)
    client = MessageClient(f"grpc://127.0.0.1:{server.port}")
    try:
        message = Envelope.json("signal", "baseline", {"n": 1})
        assert client.send(message) == Receipt(message.message_id, True)
    finally:
        client.close()
        server.shutdown()


def test_remote_plaintext_and_unauthenticated_tls_binds_fail(inbox, tmp_path):
    with pytest.raises(ValueError, match="Remote Flight"):
        MessageServer("grpc://0.0.0.0:0", inbox=inbox)
    ca, certificate, key = _server_material(tmp_path / "certs", "IP:127.0.0.1")
    with pytest.raises(ValueError, match="Remote Flight"):
        MessageServer(
            "grpc+tls://0.0.0.0:0",
            inbox=inbox,
            security=FlightServerSecurity(certificate=certificate, private_key=key),
        )
    del ca
    with pytest.raises(ValueError, match="Remote Flight"):
        MessageClient("grpc://example.com:8815")


def test_explicit_insecure_remote_bind_is_opt_in(inbox):
    server = MessageServer(
        "grpc://127.0.0.1:0",
        inbox=inbox,
        security=FlightServerSecurity(allow_insecure=True),
    )
    try:
        assert server.port > 0
    finally:
        server.shutdown()
    remote = MessageServer(
        "grpc://0.0.0.0:0",
        inbox=inbox,
        security=FlightServerSecurity(allow_insecure=True),
    )
    try:
        assert remote.port > 0
    finally:
        remote.shutdown()


def test_bearer_rpc_rejects_missing_and_wrong_tokens(inbox, tmp_path):
    ca, certificate, key = _server_material(tmp_path / "certs", "DNS:localhost,IP:127.0.0.1")
    security = FlightServerSecurity(certificate=certificate, private_key=key, bearer_token=TOKEN)
    assert TOKEN not in repr(security)
    server = MessageServer("grpc+tls://127.0.0.1:0", inbox=inbox, security=security)
    location = f"grpc+tls://127.0.0.1:{server.port}"
    try:
        raw = flight.connect(location, tls_root_certs=ca)
        try:
            _assert_unauthenticated(lambda: list(raw.list_actions()))
            _assert_unauthenticated(lambda: list(raw.list_flights()))
            _assert_unauthenticated(
                lambda: raw.get_flight_info(flight.FlightDescriptor.for_command(b"x"))
            )
            _assert_unauthenticated(
                lambda: raw.get_schema(flight.FlightDescriptor.for_command(b"x"))
            )
            _assert_unauthenticated(lambda: raw.do_get(flight.Ticket(b"00")))

            def rejected_put():
                writer, _metadata = raw.do_put(
                    flight.FlightDescriptor.for_command(b"x"),
                    pa.table({"n": [1]}).schema,
                )
                try:
                    writer.write_table(pa.table({"n": [1]}))
                    writer.close()
                except Exception:
                    writer.close()
                    raise

            _assert_unauthenticated(rejected_put)
        finally:
            raw.close()
        with pytest.raises(flight.FlightUnauthenticatedError) as caught:
            MessageClient(
                location,
                security=FlightClientSecurity(root_certificates=ca, bearer_token="wrong-token"),
            )
        assert TOKEN not in str(caught.value)
        client = MessageClient(
            location,
            security=FlightClientSecurity(root_certificates=ca, bearer_token=TOKEN),
        )
        try:
            message = Envelope.json("signal", "secure", {"n": 2})
            assert client.send(message) == Receipt(message.message_id, True)
        finally:
            client.close()
    finally:
        server.shutdown()


def test_untrusted_certificate_and_wrong_host_fail(inbox, tmp_path):
    ca, certificate, key = _server_material(tmp_path / "good", "DNS:localhost,IP:127.0.0.1")
    other, _other_key = _ca(tmp_path / "other", "other")
    server = MessageServer(
        "grpc+tls://127.0.0.1:0",
        inbox=inbox,
        security=FlightServerSecurity(certificate=certificate, private_key=key, bearer_token=TOKEN),
    )
    try:
        with pytest.raises(flight.FlightUnavailableError):
            MessageClient(
                f"grpc+tls://127.0.0.1:{server.port}",
                security=FlightClientSecurity(root_certificates=other, bearer_token=TOKEN),
            )
    finally:
        server.shutdown()
    wrong_ca, wrong_certificate, wrong_key = _server_material(
        tmp_path / "wrong-host", "DNS:flight.invalid", name="wrong"
    )
    wrong = MessageServer(
        "grpc+tls://127.0.0.1:0",
        inbox=inbox,
        security=FlightServerSecurity(
            certificate=wrong_certificate, private_key=wrong_key, bearer_token=TOKEN
        ),
    )
    try:
        with pytest.raises(flight.FlightUnavailableError):
            MessageClient(
                f"grpc+tls://127.0.0.1:{wrong.port}",
                security=FlightClientSecurity(root_certificates=wrong_ca, bearer_token=TOKEN),
            )
    finally:
        wrong.shutdown()
    del ca


def test_mtls_requires_a_trusted_client_certificate(inbox, tmp_path):
    ca, certificate, key = _server_material(tmp_path / "certs", "DNS:localhost,IP:127.0.0.1")
    _client_der, client_pem, client_key = _issue(
        tmp_path / "certs",
        "client",
        tmp_path / "certs" / "ca.pem",
        tmp_path / "certs" / "ca.key",
        "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n",
    )
    other, _other_key = _ca(tmp_path / "other", "other")
    _bad_der, bad_pem, bad_key = _issue(
        tmp_path / "other",
        "bad-client",
        tmp_path / "other" / "other.pem",
        tmp_path / "other" / "other.key",
        "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n",
    )
    server = MessageServer(
        "grpc+tls://127.0.0.1:0",
        inbox=inbox,
        security=FlightServerSecurity(
            certificate=certificate,
            private_key=key,
            client_certificate_authority=ca,
        ),
    )
    location = f"grpc+tls://127.0.0.1:{server.port}"
    try:
        raw = flight.connect(location, tls_root_certs=ca)
        try:
            with pytest.raises(flight.FlightUnavailableError):
                list(raw.list_actions())
        finally:
            raw.close()
        bad = flight.connect(
            location,
            tls_root_certs=ca,
            cert_chain=bad_pem,
            private_key=bad_key,
        )
        try:
            with pytest.raises(flight.FlightUnavailableError):
                list(bad.list_actions())
        finally:
            bad.close()
        client = MessageClient(
            location,
            security=FlightClientSecurity(
                root_certificates=ca,
                client_certificate=client_pem,
                client_private_key=client_key,
            ),
        )
        try:
            message = Envelope.json("signal", "mtls", {})
            assert client.send(message).durable
        finally:
            client.close()
    finally:
        server.shutdown()
    del other


def test_artifact_transfer_requires_bearer(tmp_path):
    ca, certificate, key = _server_material(tmp_path / "certs", "DNS:localhost,IP:127.0.0.1")
    server = ArtifactServer(
        LocalArtifactStore(tmp_path / "remote"),
        "grpc+tls://127.0.0.1:0",
        security=FlightServerSecurity(certificate=certificate, private_key=key, bearer_token=TOKEN),
    )
    security = FlightClientSecurity(root_certificates=ca, bearer_token=TOKEN)
    client = ArtifactClient(f"grpc+tls://127.0.0.1:{server.port}", security=security)
    local = LocalArtifactStore(tmp_path / "local")
    try:
        table = pa.table({"n": [1, 2]})
        remote = client.put(table)
        assert local.read_table(client.get(remote, local)).equals(table)
        raw = flight.connect(f"grpc+tls://127.0.0.1:{server.port}", tls_root_certs=ca)
        try:
            _assert_unauthenticated(lambda: raw.do_get(flight.Ticket(remote.sha256.encode())))
        finally:
            raw.close()
    finally:
        client.close()
        server.shutdown()
