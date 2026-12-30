"""Reproduce two HTTP/1 buffer-pressure cases with a local Windows Maia build.

From the AEG-Maia repository root, run this file with Python 3.9+.
Pass the assembled executable as the first argument to override the default.
The script starts one worker with a temporary config, listens on loopback,
uses a local synthetic origin, and stops its own instance on exit.
"""
import argparse
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
import socket
import subprocess
import tempfile
import time

from maia_config import write_http_config

KIB = 1024
TOTAL = 16 * KIB
PREFIX = 6 * KIB
TEST = b't' * (4 * KIB)
END = b'\r\n\r\n'
FLAGS = getattr(subprocess, 'CREATE_NO_WINDOW', 0)


def listen():
    sock = socket.socket()
    sock.bind(('127.0.0.1', 0))
    sock.listen()
    sock.settimeout(5)
    return sock


def client(addr, path, post=False, total=TOTAL):
    sock = socket.create_connection(addr, timeout=5)
    method = 'POST' if post else 'GET'
    length = f'Content-Length: {total}\r\n' if post else ''
    try:
        sock.sendall((f'{method} /{path} HTTP/1.1\r\nHost: localhost\r\n'
                      f'{length}Connection: close\r\n\r\n').encode())
    except Exception:
        sock.close()
        raise
    return sock


def read_head(stream):
    data = bytearray()
    while not data.endswith(END):
        part = stream.read(1)
        if not part or len(data) > 32768:
            raise RuntimeError(f'Invalid HTTP head {data[:80]!r}')
        data.extend(part)
    return bytes(data)


def check_data(stream, expected):
    data = stream.read(len(expected))
    if data != expected:
        raise RuntimeError(f'Unexpected body, got {len(data)} of {len(expected)} expected bytes')


def require_ok(stream):
    head = read_head(stream)
    if not head.startswith(b'HTTP/1.1 200 '):
        raise RuntimeError(f'First request failed {head[:80]!r}')


def second_request(addr):
    # The first connection has no pending bytes and is waiting for more input.
    time.sleep(0.015)
    with client(addr, 'test') as sock, sock.makefile('rb') as stream:
        code = int(read_head(stream).split()[1])
        if code == 200:
            check_data(stream, TEST)
        elif code != 503:
            raise RuntimeError(f'Unexpected second status {code}')
        return code


def run_trial(addr, listener, direction, combined, *, large_upload=False):
    post = direction == 'upload'
    total, prefix = (64 * KIB, 24 * KIB) if large_upload else (TOTAL, PREFIX)
    with client(addr, direction, post, total) as downstream, downstream.makefile('rb') as reply:
        with listener.accept()[0] as origin:
            origin.settimeout(5)
            with origin.makefile('rb') as request:
                read_head(request)
                if post:
                    # Explicit origin reads keep the 1 KiB writes separate.
                    step = prefix if combined else KIB
                    for _ in range(prefix // step):
                        downstream.sendall(b'a' * step)
                        check_data(request, b'a' * step)
                    status = second_request(addr)
                    # Flush the rest in one write to exercise the batch boundary
                    # again, including a partial final block, under a tight limit.
                    tail = total - prefix
                    step = tail if large_upload else KIB
                    for _ in range(tail // step):
                        downstream.sendall(b'b' * step)
                        check_data(request, b'b' * step)
                    origin.sendall(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK')
                    require_ok(reply)
                    check_data(reply, b'OK')
                else:
                    head = (f'HTTP/1.1 200 OK\r\nContent-Length: {TOTAL}\r\n'
                            'Connection: close\r\n\r\n').encode()
                    if combined:
                        origin.sendall(head + b'a' * PREFIX)
                        require_ok(reply)
                    else:
                        origin.sendall(head)
                        require_ok(reply)
                        origin.sendall(b'a' * PREFIX)
                    check_data(reply, b'a' * PREFIX)
                    status = second_request(addr)
                    origin.sendall(b'b' * (TOTAL - PREFIX))
                    check_data(reply, b'b' * (TOTAL - PREFIX))
                return status


@contextmanager
def launch(binary, origin, budget):
    with listen() as available:
        addr = available.getsockname()
    config = f"""[process]
workers=1
[modules.http]
listen=["127.0.0.1:{addr[1]}"]
max_buffer_bytes={budget}
[[modules.http.routes]]
path="/test"
body="{TEST.decode()}"
[[modules.http.routes]]
path="/download"
method="GET"
proxy_pass="127.0.0.1:{origin.getsockname()[1]}"
[[modules.http.routes]]
path="/upload"
method="POST"
proxy_pass="127.0.0.1:{origin.getsockname()[1]}"
"""
    with tempfile.TemporaryDirectory(prefix='maia-proxy-review-') as folder:
        root = Path(folder)
        write_http_config(root, binary, config)
        log = root / 'server.log'
        with log.open('wb') as output:
            proc = subprocess.Popen([binary, 'run'], cwd=root, stdin=subprocess.DEVNULL,
                                    stdout=output, stderr=output, creationflags=FLAGS)
            try:
                deadline = time.monotonic() + 10
                while b'active generation=1' not in log.read_bytes():
                    if proc.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError('Failed to start Maia\n' + log.read_text(errors='replace'))
                    time.sleep(0.01)
                yield addr
            finally:
                if proc.poll() is None:
                    try:
                        subprocess.run([binary, '-s', 'stop'], cwd=root, capture_output=True,
                                       timeout=5, creationflags=FLAGS)
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', nargs='?', type=Path,
                        default=Path('target/assembled/default/target/release/aeg-maia.exe'))
    parser.add_argument('--rounds', type=int, default=10)
    parser.add_argument('--budget-kib', type=int, default=16)
    parser.add_argument('--large-upload', action='store_true',
                        help='test a 64 KiB upload with a 24 KiB prefix and a 40 KiB tail')
    parser.add_argument('--check', action='store_true', help='fail on any 503')
    args = parser.parse_args()
    if args.rounds < 1 or args.budget_kib < 16:
        parser.error('Use >= 1 round and >= 16 KiB budget for these cases')
    binary = args.binary.resolve(strict=True)
    print(f'Maia binary {binary}\nBudget {args.budget_kib} KiB, {args.rounds} trials per case')
    rejected = 0
    with listen() as origin, launch(binary, origin, args.budget_kib * KIB) as addr:
        prefix = 24 if args.large_upload else 6
        print(f'First transfer     First {prefix} KiB sent as         Second request status counts')
        cases = [] if args.large_upload else [('download', ('head then body', 'head + body'))]
        cases.append(('upload', (f'{prefix} x 1 KiB', f'1 x {prefix} KiB')))
        for direction, modes in cases:
            results = [Counter(), Counter()]
            for i in range(args.rounds):
                for mode in (i % 2, 1 - i % 2):
                    status = run_trial(addr, origin, direction, mode, large_upload=args.large_upload)
                    results[mode][status] += 1
            for label, counts in zip(modes, results):
                rejected += counts[503]
                print(f"{direction:<19}{label:<28}200={counts[200]}  503={counts[503]}")
    print('All first transfers verified. Counts are HTTP statuses, not process memory samples.')
    print('TCP can split a single write. Repeat on local loopback if results vary.')
    if args.check and rejected:
        raise SystemExit(f'{rejected} second requests failed')


if __name__ == '__main__':
    main()
