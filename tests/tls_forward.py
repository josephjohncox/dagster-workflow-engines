"""Test-only TLS terminator in front of a plaintext HTTP/2 listener.

`temporal server start-dev` cannot terminate TLS. This forwarder accepts TLS
or mTLS, then copies bytes to a loopback server. It does not authorize API
keys, namespaces, or callers, and it is not a production Temporal frontend.
"""

import socket
import ssl
import threading


class TlsForwarder:
    def __init__(
        self,
        backend: tuple[str, int],
        certificate: str,
        private_key: str,
        *,
        client_ca: str | None = None,
    ):
        self.backend = backend
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.minimum_version = ssl.TLSVersion.TLSv1_2
        self.context.load_cert_chain(certificate, private_key)
        self.context.set_alpn_protocols(["h2"])
        if client_ca is not None:
            self.context.verify_mode = ssl.CERT_REQUIRED
            self.context.load_verify_locations(client_ca)
        self.socket = socket.socket()
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket.bind(("127.0.0.1", 0))
        self.socket.listen(64)
        self.port = self.socket.getsockname()[1]
        self._stopped = False
        self._thread = threading.Thread(target=self._accept, name="tls-forward", daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._stopped = True
        self.socket.close()

    def _accept(self) -> None:
        while not self._stopped:
            try:
                connection, _address = self.socket.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(connection,), daemon=True).start()

    def _handle(self, connection: socket.socket) -> None:
        try:
            peer = self.context.wrap_socket(connection, server_side=True)
        except ssl.SSLError:
            connection.close()
            return
        try:
            upstream = socket.create_connection(self.backend, timeout=10)
        except OSError:
            peer.close()
            return
        workers = (
            threading.Thread(target=_copy, args=(peer, upstream)),
            threading.Thread(target=_copy, args=(upstream, peer)),
        )
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join()
        peer.close()
        upstream.close()


def _copy(source: socket.socket, destination: socket.socket) -> None:
    try:
        while True:
            chunk = source.recv(65536)
            if not chunk:
                break
            destination.sendall(chunk)
    except OSError:
        return
    finally:
        try:
            destination.shutdown(socket.SHUT_WR)
        except OSError:
            return
