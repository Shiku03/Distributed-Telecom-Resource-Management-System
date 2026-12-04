"""Milestone 11 - RPC layer (stdlib only).

RPCServer / RPCClient: length-prefixed JSON frames over TCP. A client stub
marshals (method, args) into a frame; the server stub dispatches to a handler
and returns (ok, result | error). Each call has a timeout; a transport failure
triggers one reconnect and one retry. Retries are at-least-once, so handlers
that change state must be idempotent or version-checked (see dsm.py).

RESTServer / RESTClient: the same handlers over HTTP/1.1 keep-alive
(POST /<method>, JSON body). Used only to compare overhead with the RPC path.
"""
import http.client
import json
import socket
import socketserver
import struct
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_HDR = struct.Struct("!I")


class RPCError(Exception):
    """Transport failure (timeout, reset, refused) after the retry."""


class RemoteError(Exception):
    """The handler raised on the server side."""


def _recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("peer closed connection")
        buf.extend(chunk)
    return bytes(buf)


def send_frame(sock, obj):
    data = json.dumps(obj, separators=(",", ":")).encode()
    sock.sendall(_HDR.pack(len(data)) + data)
    return _HDR.size + len(data)


def recv_frame(sock):
    (n,) = _HDR.unpack(_recv_exact(sock, _HDR.size))
    return json.loads(_recv_exact(sock, n))


class RPCServer:
    def __init__(self, handlers, host="127.0.0.1", port=0):
        self.handlers = dict(handlers)
        self.calls_served = 0
        self._count_lock = threading.Lock()
        self._alive = True
        server = self

        class _Handler(socketserver.BaseRequestHandler):
            def handle(self):
                sock = self.request
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                while server._alive:
                    try:
                        req = recv_frame(sock)
                    except (ConnectionError, OSError, json.JSONDecodeError):
                        return
                    if not server._alive:          # a killed node stops answering at once
                        return
                    fn = server.handlers.get(req.get("m"))
                    try:
                        if fn is None:
                            raise KeyError(f"no such method {req.get('m')!r}")
                        resp = {"ok": True, "r": fn(**req.get("a", {}))}
                    except Exception as exc:       # reported to the caller, not raised here
                        resp = {"ok": False, "e": f"{type(exc).__name__}: {exc}"}
                    with server._count_lock:
                        server.calls_served += 1
                    try:
                        send_frame(sock, resp)
                    except OSError:
                        return

        class _TCP(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        self._srv = _TCP((host, port), _Handler)
        self.address = self._srv.server_address
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._alive = False
        self._srv.shutdown()
        self._srv.server_close()


class RPCClient:
    """Client stub: one persistent connection, per-call timeout, one retry."""

    def __init__(self, address, timeout=2.0):
        self.address = tuple(address)
        self.timeout = timeout
        self._sock = None
        self._lock = threading.Lock()
        self.bytes_out = 0
        self.calls = 0
        self.retries = 0

    def _connect(self):
        s = socket.create_connection(self.address, timeout=self.timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock = s

    def close(self):
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def call(self, method, **args):
        with self._lock:
            last = None
            for attempt in range(2):
                try:
                    if self._sock is None:
                        self._connect()
                    self._sock.settimeout(self.timeout)
                    self.bytes_out += send_frame(self._sock, {"m": method, "a": args})
                    resp = recv_frame(self._sock)
                    self.calls += 1
                    if not resp["ok"]:
                        raise RemoteError(resp["e"])
                    return resp["r"]
                except RemoteError:
                    raise
                except (OSError, ConnectionError, json.JSONDecodeError) as exc:
                    last = exc
                    self.close()
                    if attempt == 0:
                        self.retries += 1
            raise RPCError(f"{method} to {self.address} failed: {last}")


class RESTServer:
    """Same handlers over HTTP/1.1 keep-alive: POST /<method> with a JSON body."""

    def __init__(self, handlers, host="127.0.0.1", port=0):
        table = dict(handlers)

        class _H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            # Without this, headers and body go out as separate small segments and
            # Nagle + delayed ACK add ~40 ms per call on keep-alive connections.
            disable_nagle_algorithm = True

            def log_message(self, *args):
                pass

            def do_POST(self):
                n = int(self.headers.get("Content-Length", 0))
                req = json.loads(self.rfile.read(n) or b"{}")
                fn = table.get(self.path.lstrip("/"))
                try:
                    if fn is None:
                        raise KeyError(self.path)
                    body, code = {"ok": True, "r": fn(**req)}, 200
                except Exception as exc:
                    body, code = {"ok": False, "e": f"{type(exc).__name__}: {exc}"}, 500
                data = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self._srv = ThreadingHTTPServer((host, port), _H)
        self._srv.daemon_threads = True
        self.address = self._srv.server_address
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self):
        self._srv.shutdown()
        self._srv.server_close()


class RESTClient:
    def __init__(self, address, timeout=2.0):
        self.address = tuple(address)
        self.timeout = timeout
        self._conn = None
        self._lock = threading.Lock()
        self.bytes_out = 0
        self.calls = 0

    def call(self, method, **args):
        payload = json.dumps(args).encode()
        with self._lock:
            last = None
            for _attempt in range(2):
                try:
                    if self._conn is None:
                        self._conn = http.client.HTTPConnection(*self.address, timeout=self.timeout)
                    self._conn.request("POST", "/" + method, body=payload,
                                       headers={"Content-Type": "application/json"})
                    data = self._conn.getresponse().read()
                    self.bytes_out += len(payload)
                    self.calls += 1
                    body = json.loads(data)
                    if not body["ok"]:
                        raise RemoteError(body["e"])
                    return body["r"]
                except RemoteError:
                    raise
                except (OSError, http.client.HTTPException, json.JSONDecodeError) as exc:
                    last = exc
                    self._conn = None
            raise RPCError(f"REST {method} failed: {last}")
