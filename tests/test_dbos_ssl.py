import os
import subprocess

import pytest
import sqlalchemy as sa
from dagster_workflow_engines.dbos import apply_postgres_ssl, postgres_ssl_options
from dbos import DBOSClient
from dbos._dbos_config import process_config

pytestmark = [pytest.mark.integration, pytest.mark.postgres, pytest.mark.dbos]


def _url() -> str:
    url = os.getenv("DBOS_TEST_DATABASE_URL") or os.getenv("POSTGRES_TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set DBOS_TEST_DATABASE_URL to the disposable TLS PostgreSQL database")
    return url


def _password_leaked(text: str, secret: str | None) -> bool:
    if not secret:
        return False
    return f":{secret}@" in text or f"password={secret}" in text or f"password '{secret}'" in text


def _redacted_failure(exc: BaseException, secret: str | None) -> None:
    text = str(exc)
    if _password_leaked(text, secret):
        raise AssertionError("database password appeared in the driver error")
    lowered = text.lower()
    if "ssl" not in lowered and "certificate" not in lowered and "password" not in lowered:
        raise AssertionError("connection failed without an SSL or authentication error")


def test_ssl_query_survives_dbos_config_and_engine_rewrite():
    original = (
        "postgresql+psycopg://app:secret-value@db.example:5432/workflows"
        "?sslmode=verify-full&sslrootcert=/tmp/ca.pem&sslcert=/tmp/client.pem&sslkey=/tmp/client.key"
    )
    merged = apply_postgres_ssl(original, {"sslmode": "verify-full", "sslcrl": "/tmp/crl.pem"})
    parsed = sa.make_url(merged)
    assert parsed.password == "secret-value"
    assert parsed.query["sslmode"] == "verify-full"
    assert parsed.query["sslrootcert"] == "/tmp/ca.pem"
    assert parsed.query["sslcert"] == "/tmp/client.pem"
    assert parsed.query["sslkey"] == "/tmp/client.key"
    assert parsed.query["sslcrl"] == "/tmp/crl.pem"
    processed = process_config(
        data={"name": "security-ssl", "system_database_url": merged}  # type: ignore[arg-type]
    )
    stored_url = processed.get("system_database_url")
    assert isinstance(stored_url, str)
    stored = sa.make_url(stored_url)
    assert stored.query["sslmode"] == "verify-full"
    assert stored.query["sslrootcert"] == "/tmp/ca.pem"
    rewritten = stored.set(drivername="postgresql+psycopg")
    assert rewritten.query["sslkey"] == "/tmp/client.key"
    assert postgres_ssl_options({"dbos_sslmode": "require"}) == {"sslmode": "require"}
    with pytest.raises(ValueError, match="PostgreSQL system database"):
        apply_postgres_ssl("sqlite:///tmp/db.sqlite", {"sslmode": "require"})


@pytest.mark.verify_full
def test_live_verify_full_dbos_connection_and_rejections(tmp_path):
    url = _url()
    parsed = sa.make_url(url)
    secret = parsed.password
    if parsed.query.get("sslmode") != "verify-full":
        raise AssertionError("TLS test database URL is not pinned to sslmode=verify-full")
    import psycopg

    postgres_url = parsed.set(drivername="postgresql").render_as_string(hide_password=False)
    with psycopg.connect(postgres_url, connect_timeout=5) as connection:
        row = connection.execute(
            "select ssl, version from pg_stat_ssl where pid = pg_backend_pid()"
        ).fetchone()
    assert row is not None
    assert row[0] is True
    assert str(row[1]).startswith("TLSv1.")

    client = DBOSClient(system_database_url=url, retry_connection_errors=False)
    try:
        assert client is not None
    finally:
        client.destroy()

    other = tmp_path / "other-ca.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(tmp_path / "other-ca.key"),
            "-out",
            str(other),
            "-days",
            "2",
            "-subj",
            "/CN=untrusted-test-ca",
        ],
        check=True,
        capture_output=True,
    )
    unknown = apply_postgres_ssl(url, {"sslrootcert": str(other)})
    with pytest.raises(Exception) as unknown_ca:
        DBOSClient(system_database_url=unknown, retry_connection_errors=False)
    _redacted_failure(unknown_ca.value, secret)

    host = parsed.host or "127.0.0.1"
    query = dict(parsed.query)
    query["hostaddr"] = host
    wrong_host = parsed.set(host="untrusted.invalid", query=query).render_as_string(
        hide_password=False
    )
    with pytest.raises(Exception) as wrong_name:
        DBOSClient(system_database_url=wrong_host, retry_connection_errors=False)
    _redacted_failure(wrong_name.value, secret)

    wrong_password = parsed.set(password="invalid-test-password").render_as_string(
        hide_password=False
    )
    with pytest.raises(Exception) as bad_password:
        DBOSClient(system_database_url=wrong_password, retry_connection_errors=False)
    text = str(bad_password.value)
    if _password_leaked(text, secret):
        raise AssertionError("database password appeared in the driver error")
    if "invalid-test-password" in text:
        raise AssertionError("replacement password appeared in the driver error")
