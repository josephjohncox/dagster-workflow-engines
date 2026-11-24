"""Temporal client TLS and API-key settings.

Loopback targets may stay plaintext for the development server. Any other
address requires TLS plus either an API key or a client certificate unless
``allow_insecure`` is set. Secrets stay in the client connect arguments and
out of execution identities.
"""

import ipaddress
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True, repr=False)
class TemporalTls:
    server_root_ca_cert: bytes | None = None
    client_cert: bytes | None = None
    client_private_key: bytes | None = None
    domain: str | None = None
    server_name: str | None = None

    def __repr__(self) -> str:
        return (
            "TemporalTls("
            f"server_ca={self.server_root_ca_cert is not None}, "
            f"client_cert={self.client_cert is not None}, "
            f"domain={self.domain is not None}, "
            f"server_name={self.server_name is not None})"
        )


@dataclass(frozen=True, repr=False)
class TemporalSecurity:
    tls: TemporalTls | bool | None = None
    api_key: str | None = None
    allow_insecure: bool = False

    def __repr__(self) -> str:
        tls = "custom" if isinstance(self.tls, TemporalTls) else self.tls
        return (
            "TemporalSecurity("
            f"tls={tls}, api_key={'set' if self.api_key else 'unset'}, "
            f"allow_insecure={self.allow_insecure})"
        )


def security_from_mapping(config: dict) -> TemporalSecurity | None:
    """Build connection security from adapter configuration.

    Missing historical keys keep the plaintext loopback behavior. PEM paths are
    read here and are not returned as text.
    """

    api_key = _text(config.get("temporal_api_key"))
    allow_insecure = _flag(config.get("temporal_allow_insecure"))
    tls_requested = _flag(config.get("temporal_tls"))
    domain = _text(config.get("temporal_tls_domain"))
    server_name = _text(config.get("temporal_tls_server_name"))
    ca = _read_pem(config.get("temporal_tls_ca_path"))
    cert = _read_pem(config.get("temporal_tls_cert_path"))
    key = _read_pem(config.get("temporal_tls_key_path"))
    if not any((api_key, allow_insecure, tls_requested, domain, server_name, ca, cert, key)):
        return None
    if (cert is None) != (key is None):
        raise ValueError("Temporal mTLS requires both a client certificate and a private key")
    tls: TemporalTls | bool | None = None
    if any((ca, cert, key, domain, server_name)):
        tls = TemporalTls(ca, cert, key, domain, server_name)
    elif tls_requested:
        tls = True
    return TemporalSecurity(tls=tls, api_key=api_key, allow_insecure=allow_insecure)


def temporal_connect_kwargs(address: str, security: TemporalSecurity | None) -> dict[str, Any]:
    """Return ``Client.connect`` arguments for one target address."""

    security = security or TemporalSecurity()
    if security.api_key == "":
        raise ValueError("Temporal API key must be non-empty when set")
    authenticated = security.api_key is not None or _client_certificate(security.tls)
    encrypted = security.api_key is not None or security.tls not in (None, False)
    if not _loopback(address) and not security.allow_insecure and not (encrypted and authenticated):
        raise ValueError(
            "Remote Temporal targets require TLS and an API key or client certificate; "
            "set temporal_allow_insecure to opt in"
        )
    kwargs: dict[str, Any] = {}
    if isinstance(security.tls, TemporalTls):
        from temporalio.service import TLSConfig

        kwargs["tls"] = TLSConfig(
            server_root_ca_cert=security.tls.server_root_ca_cert,
            domain=security.tls.domain,
            client_cert=security.tls.client_cert,
            client_private_key=security.tls.client_private_key,
            verification_server_name=security.tls.server_name,
        )
    elif security.tls is True:
        kwargs["tls"] = True
    if security.api_key is not None:
        kwargs["api_key"] = security.api_key
    return kwargs


def redact_connection_error(
    error: BaseException, security: TemporalSecurity | None
) -> BaseException:
    secret = security.api_key if security is not None else None
    if secret and secret in str(error):
        return ConnectionError("Temporal connection failed")
    return error


def _client_certificate(tls: TemporalTls | bool | None) -> bool:
    return isinstance(tls, TemporalTls) and tls.client_cert is not None


def _loopback(address: str) -> bool:
    host = address
    if address.startswith("["):
        end = address.find("]")
        host = address[1:end] if end > 1 else address
    elif address.count(":") == 1:
        host = address.split(":", 1)[0]
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _text(value) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _flag(value) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def _read_pem(value) -> bytes | None:
    path = _text(value)
    if path is None:
        return None
    try:
        data = Path(path).read_bytes()
    except OSError as exc:
        raise ValueError("Unable to read Temporal TLS material") from exc
    if b"-----BEGIN " not in data:
        raise ValueError("Temporal TLS material is not a PEM document")
    return data
