"""Linux h2c and TLS interop. Requires grpcio and openssl with req -addext.

AEG_MAIA_TEST_BIN=/absolute/path/to/aeg-maia python3 tests/common/grpc_proxy.py
"""

import os
import queue
import signal
import socket
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Event

import grpc


SERVICE = "maia.test.Echo"
PREFIX = f"/{SERVICE}/"
TIMEOUT = 10
BINARY = b"\x00\x80\xff"
MESSAGE = "permission denied % 你好"


def unary(request, context):
    metadata = dict(context.invocation_metadata())
    assert metadata["x-trace"] == "test"
    assert metadata["x-opaque-bin"] == BINARY
    # Sending a deadline also checks preservation of grpc-timeout.
    assert 0 < context.time_remaining() <= TIMEOUT + 1
    context.send_initial_metadata((("x-initial-bin", BINARY),))
    context.set_trailing_metadata((("x-final", "one"), ("x-final", "two")))
    return request


def collect(requests, context):
    return b"".join(requests)


def expand(request, context):
    yield request
    yield request[::-1]
    context.set_trailing_metadata((("x-final-bin", BINARY), ("grpc-status-details-bin", BINARY)))
    context.abort(grpc.StatusCode.PERMISSION_DENIED, MESSAGE)


def chat(requests, context):
    for request in requests:
        yield request
    context.set_trailing_metadata((("x-finished", "yes"),))


def refuse(request, context):
    # No initial metadata or DATA precedes the error.
    context.abort(grpc.StatusCode.UNIMPLEMENTED, "method unavailable")


@contextmanager
def origin(credentials):
    cancelled = Event()

    def hold(requests, context):
        context.add_callback(cancelled.set)
        yield next(requests)
        cancelled.wait(TIMEOUT)

    methods = {
        "Unary": grpc.unary_unary_rpc_method_handler(unary),
        "Collect": grpc.stream_unary_rpc_method_handler(collect),
        "Expand": grpc.unary_stream_rpc_method_handler(expand),
        "Chat": grpc.stream_stream_rpc_method_handler(chat),
        "Refuse": grpc.unary_unary_rpc_method_handler(refuse),
        "Hold": grpc.stream_stream_rpc_method_handler(hold),
    }
    with ThreadPoolExecutor(max_workers=4) as pool:
        server = grpc.server(pool)
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(SERVICE, methods),))
        if credentials:
            key, cert = credentials
            tls = grpc.ssl_server_credentials(((key, cert),))
            port = server.add_secure_port("127.0.0.1:0", tls)
        else:
            port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            yield f"127.0.0.1:{port}", cancelled
        finally:
            server.stop(0).wait(TIMEOUT)


def certificate(directory):
    subprocess.run(
        [
            "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
            "-days", "1", "-subj", "/CN=localhost",
            "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-addext", "basicConstraints=critical,CA:FALSE",
            "-keyout", "key.pem", "-out", "cert.pem",
        ],
        cwd=directory, check=True, timeout=TIMEOUT, stderr=subprocess.PIPE,
    )
    return (directory / "key.pem").read_bytes(), (directory / "cert.pem").read_bytes()


@contextmanager
def proxy(binary, directory, address, credentials):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        front = f"127.0.0.1:{listener.getsockname()[1]}"
        scheme = "https" if credentials else "http"
        config = f"""
[process]
workers = 1
listen = []
pid_file = "http.pid"
drain_timeout_ms = 0

[modules.http]
version = "v2"
listen = ["{front}"]
max_body_bytes = 4194304

[[modules.http.routes]]
method = "POST"
match_type = "prefix"
path = "{PREFIX}"
proxy_pass = "{scheme}://{address}"
proxy_http_version = "v2"
"""
        if credentials:
            config += """
[modules.http.routes.proxy_tls]
server_name = "localhost"
ca_file = "cert.pem"

[modules.http.tls]
certificate = "cert.pem"
private_key = "key.pem"
"""
        (directory / "http.toml").write_text(config, encoding="utf-8")
    master = subprocess.Popen(
        [binary, "run", "-c", "http.toml"], cwd=directory, start_new_session=True
    )
    try:
        options = (("grpc.enable_http_proxy", 0),)
        if credentials:
            tls = grpc.ssl_channel_credentials(root_certificates=credentials[1])
            client = grpc.secure_channel(front, tls, options=options)
        else:
            client = grpc.insecure_channel(front, options=options)
        with client:
            ready = grpc.channel_ready_future(client)
            for _ in range(TIMEOUT * 10):
                if master.poll() is not None:
                    raise RuntimeError(f"Maia exited with code {master.returncode}")
                try:
                    ready.result(timeout=0.1)
                    break
                except grpc.FutureTimeoutError:
                    continue
            else:
                raise TimeoutError("Maia did not start")
            yield client
    finally:
        if master.poll() is None:
            master.send_signal(signal.SIGQUIT)
            try:
                master.wait(timeout=TIMEOUT)
            except subprocess.TimeoutExpired:
                os.killpg(master.pid, signal.SIGKILL)
                master.wait()
                raise
    assert master.returncode == 0


def exercise(channel, cancelled):
    payload = bytes(range(256)) * 1024
    echo = channel.unary_unary(PREFIX + "Unary")
    data, call = echo.with_call(
        payload,
        metadata=(("x-trace", "test"), ("x-opaque-bin", BINARY)),
        compression=grpc.Compression.Gzip,
        timeout=TIMEOUT,
    )
    assert data == payload
    assert dict(call.initial_metadata())["x-initial-bin"] == BINARY
    assert [v for k, v in call.trailing_metadata() if k == "x-final"] == ["one", "two"]

    collect_all = channel.stream_unary(PREFIX + "Collect")
    assert collect_all(iter([b"a", payload, b"b"]), timeout=TIMEOUT) == b"a" + payload + b"b"

    stream = channel.unary_stream(PREFIX + "Expand")(b"abc", timeout=TIMEOUT)
    assert next(stream) == b"abc"
    assert next(stream) == b"cba"
    try:
        next(stream)
    except grpc.RpcError as error:
        assert error.code() == grpc.StatusCode.PERMISSION_DENIED, error
        assert error.details() == MESSAGE
        assert dict(error.trailing_metadata())["x-final-bin"] == BINARY
        assert dict(error.trailing_metadata())["grpc-status-details-bin"] == BINARY
    else:
        raise AssertionError("missing terminal gRPC error")

    # Keep a sibling RPC open until the first echo arrives. Cancellation
    # must reach its server without waiting for the request iterator to end.
    held = queue.Queue()
    held.put(b"hold")
    pending = channel.stream_stream(PREFIX + "Hold")(
        iter(lambda: held.get(timeout=TIMEOUT), None), timeout=TIMEOUT
    )
    assert next(pending) == b"hold"

    # Each turn exceeds the initial HTTP/2 flow-control window. Withhold
    # the next message and request EOF until the matching reply arrives.
    send = queue.Queue()
    messages = iter(lambda: send.get(timeout=TIMEOUT), None)
    replies = channel.stream_stream(PREFIX + "Chat")(messages, timeout=TIMEOUT)
    try:
        for i in range(4):
            message = bytes([i]) + payload
            send.put(message)
            assert next(replies) == message
            if i == 0:
                assert pending.cancel()
                assert cancelled.wait(TIMEOUT / 2), "origin did not receive cancellation"
    finally:
        held.put(None)
        send.put(None)
    assert list(replies) == []
    assert dict(replies.trailing_metadata())["x-finished"] == "yes"

    try:
        channel.unary_unary(PREFIX + "Refuse")(b"", timeout=TIMEOUT)
    except grpc.RpcError as error:
        assert error.code() == grpc.StatusCode.UNIMPLEMENTED, error
        assert error.details() == "method unavailable"
    else:
        raise AssertionError("missing Trailers-Only response")


if __name__ == "__main__":
    app = Path(os.environ["AEG_MAIA_TEST_BIN"]).resolve(strict=True)
    for mode in ("h2c", "TLS"):
        with tempfile.TemporaryDirectory(prefix="maia-grpc-") as root:
            path = Path(root)
            pair = certificate(path) if mode == "TLS" else None
            with origin(pair) as (backend, cancelled):
                with proxy(app, path, backend, pair) as client:
                    exercise(client, cancelled)
        print(f"gRPC {mode} passed all four RPC modes, cancellation and Trailers-Only")
