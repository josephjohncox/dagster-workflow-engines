"""Explicit Flight TLS, bearer authentication, and mTLS.

Loopback plaintext remains available for local callers. A remote or wildcard
bind must use TLS and either a bearer token or client certificates unless the
operator sets ``allow_insecure``.
"""

import hmac
import ipaddress
from dataclasses import dataclass
from urllib.parse import urlparse

import pyarrow.flight as flight

_FLIGHT_SCHEMES = {"grpc", "grpc+tls", "grpc+unix"}


@dataclass(frozen=True, repr=False)
class FlightServerSecurity:
    """Server certificate, optional client CA, and optional bearer token."""

    certificate: bytes | None = None
    private_key: bytes | None = None
    client_certificate_authority: bytes | None = None
    bearer_token: str | None = None
    allow_insecure: bool = False

    def __repr__(self) -> str:
        return (
            "FlightServerSecurity("
            f"tls={self.certificate is not None}, "
            f"mtls={self.client_certificate_authority is not None}, "
            f"bearer={'set' if self.bearer_token else 'unset'}, "
            f"allow_insecure={self.allow_insecure})"
        )


@dataclass(frozen=True, repr=False)
class FlightClientSecurity:
    """Trust bundle, optional client certificate, and optional bearer token."""

    root_certificates: bytes | None = None
    client_certificate: str | None = None
    client_private_key: str | None = None
    bearer_token: str | None = None
    allow_insecure: bool = False

    def __repr__(self) -> str:
        return (
            "FlightClientSecurity("
            f"trust={self.root_certificates is not None}, "
            f"mtls={self.client_certificate is not None}, "
            f"bearer={'set' if self.bearer_token else 'unset'}, "
            f"allow_insecure={self.allow_insecure})"
        )


class _BearerServerAuth(flight.ServerAuthHandler):
    def __init__(self, token: bytes):
        self._token = token

    def authenticate(self, outgoing, incoming):
        presented = incoming.read()
        if not _same_token(presented, self._token):
            raise flight.FlightUnauthenticatedError("authentication failed")
        outgoing.write(b"ok")

    def is_valid(self, token):
        if not _same_token(token, self._token):
            raise flight.FlightUnauthenticatedError("authentication failed")
        return "workflow-ipc"


class _BearerClientAuth(flight.ClientAuthHandler):
    def __init__(self, token: bytes):
        self._token = token

    def authenticate(self, outgoing, incoming):
        outgoing.write(self._token)
        incoming.read()

    def get_token(self):
        return self._token


class SecuredFlightServer(flight.FlightServerBase):
    """Flight server that rejects unauthenticated peers when auth is configured.

    Subclasses authorize at the start of every method they implement. Methods
    they do not implement call ``reject_unsupported`` so the peer is still
    checked before the server reports that the RPC is unavailable.
    """

    def __init__(
        self,
        location: str = "grpc://127.0.0.1:0",
        *,
        security: FlightServerSecurity | None = None,
    ):
        self._security = security or FlightServerSecurity()
        checked, options = server_bind(location, self._security)
        super().__init__(checked, **options)

    def _authorize(self, context) -> None:
        security = self._security
        if security.bearer_token is None and security.client_certificate_authority is None:
            return
        if not context.peer_identity():
            raise flight.FlightUnauthenticatedError("authentication required")

    def reject_unsupported(self, context) -> None:
        self._authorize(context)
        raise flight.FlightServerError("unsupported flight method")

    def list_flights(self, context, _criteria):
        self.reject_unsupported(context)

    def get_flight_info(self, context, _descriptor):
        self.reject_unsupported(context)

    def get_schema(self, context, _descriptor):
        self.reject_unsupported(context)

    def do_exchange(self, context, _descriptor, _reader, _writer):
        self.reject_unsupported(context)


def server_bind(location: str, security: FlightServerSecurity) -> tuple[str, dict]:
    """Validate a bind location and return FlightServerBase keyword options."""

    scheme, local = _classify(location)
    _reject_incomplete_tls(security)
    token = _token_bytes(security.bearer_token) if security.bearer_token is not None else None
    tls = security.certificate is not None
    mtls = security.client_certificate_authority is not None
    if tls and scheme != "grpc+tls":
        raise ValueError("TLS material requires a grpc+tls:// location")
    if scheme == "grpc+tls" and not tls:
        raise ValueError("grpc+tls:// requires a server certificate and private key")
    if mtls and not tls:
        raise ValueError("mTLS requires a server certificate and private key")
    if not local and not security.allow_insecure and (not tls or not (token is not None or mtls)):
        raise ValueError(
            "Remote Flight binds require TLS and bearer or mTLS authentication; "
            "set allow_insecure to opt in to an unauthenticated or plaintext listener"
        )
    options: dict = {}
    if tls:
        options["tls_certificates"] = [(security.certificate, security.private_key)]
    if mtls:
        options["verify_client"] = True
        options["root_certificates"] = security.client_certificate_authority
    if token is not None:
        options["auth_handler"] = _BearerServerAuth(token)
    return location, options


def connect_flight(location: str, security: FlightClientSecurity | None = None):
    """Open a Flight client and perform the bearer handshake when configured."""

    security = security or FlightClientSecurity()
    scheme, local = _classify(location)
    if security.client_certificate is not None and security.client_private_key is None:
        raise ValueError("A client certificate requires its private key")
    if security.client_private_key is not None and security.client_certificate is None:
        raise ValueError("A client private key requires its certificate")
    if scheme == "grpc+tls" and security.root_certificates is None:
        raise ValueError("grpc+tls:// requires an explicit server trust bundle")
    if not local and scheme != "grpc+tls" and not security.allow_insecure:
        raise ValueError(
            "Remote Flight clients require TLS; set allow_insecure to opt in to plaintext"
        )
    kwargs = {}
    if security.root_certificates is not None:
        kwargs["tls_root_certs"] = security.root_certificates
    if security.client_certificate is not None:
        kwargs["cert_chain"] = security.client_certificate
        kwargs["private_key"] = security.client_private_key
    client = flight.connect(location, **kwargs)
    if security.bearer_token is not None:
        try:
            client.authenticate(_BearerClientAuth(_token_bytes(security.bearer_token)))
        except Exception:
            client.close()
            raise
    return client


def _classify(location: str) -> tuple[str, bool]:
    parsed = urlparse(location)
    if parsed.scheme not in _FLIGHT_SCHEMES:
        raise ValueError("Flight location scheme must be grpc, grpc+tls, or grpc+unix")
    if parsed.scheme == "grpc+unix":
        if not parsed.path:
            raise ValueError("grpc+unix location requires a socket path")
        return parsed.scheme, True
    host = parsed.hostname
    if not host:
        raise ValueError("Flight location requires a host")
    return parsed.scheme, _loopback(host)


def _loopback(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _reject_incomplete_tls(security: FlightServerSecurity) -> None:
    if (security.certificate is None) != (security.private_key is None):
        raise ValueError("Server TLS requires both a certificate and a private key")
    if security.bearer_token is not None and security.bearer_token == "":
        raise ValueError("Bearer token must be non-empty")


def _token_bytes(token: str) -> bytes:
    if not isinstance(token, str) or token == "":
        raise ValueError("Bearer token must be a non-empty string")
    return token.encode("utf-8")


def _same_token(presented, expected: bytes) -> bool:
    if not isinstance(presented, bytes) or len(presented) != len(expected):
        return False
    return hmac.compare_digest(presented, expected)
