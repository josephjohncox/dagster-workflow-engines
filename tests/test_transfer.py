import pyarrow as pa
import pytest
from workflow_ipc.artifacts import LocalArtifactStore
from workflow_ipc.transfer import ArtifactClient, ArtifactServer


@pytest.mark.flight
def test_streaming_flight_artifact_roundtrip(tmp_path):
    server = ArtifactServer(LocalArtifactStore(tmp_path / "remote"))
    client = ArtifactClient(f"grpc://127.0.0.1:{server.port}")
    local = LocalArtifactStore(tmp_path / "local")
    try:
        table = pa.table({"n": [1, 2, 3], "text": ["a", None, "c"]})
        remote = client.put(table)
        reference = client.get(remote, local)
        assert reference.sha256 == remote.sha256
        assert local.read_table(reference).equals(table)
        with pytest.raises(ValueError):
            client.get(type(remote)("grpc://other/" + remote.sha256, remote.sha256), local)
    finally:
        client.close()
        server.shutdown()
