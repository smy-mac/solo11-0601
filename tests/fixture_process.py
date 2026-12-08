"""Test-only process entry points. Crash barriers are absent from the CLI."""
import json
import os
import signal
import socket
import sys
import time

from snapshot_adjacency_store.__main__ import serve
from snapshot_adjacency_store.protocol import COMMAND_SECONDS, RESPONSE, SEND_SECONDS, decode, encode
from snapshot_adjacency_store.store import Store
from tests.processes import connect
from tests.pair_transport import PairListener


def emit(value):
    sys.stdout.buffer.write(encode(value))
    sys.stdout.buffer.flush()


def server(root, transport, address, phase, lifetime, hold):
    phase, _, occurrence = phase.partition(':')
    remaining_hits = int(occurrence or '1')

    def hook(current):
        nonlocal remaining_hits
        if current != phase:
            return
        remaining_hits -= 1
        if remaining_hits == 0:
            emit({'barrier': current, 'pid': os.getpid()})
            if hold:
                time.sleep(hold)
            else:
                while True:
                    signal.pause()

    try:
        store = Store(root, hook=hook, lifetime=lifetime)
        try:
            if transport == 'socketpair':
                listener = PairListener(fileno=int(address))
            else:
                listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            with listener:
                if transport == 'tcp':
                    listener.bind(('127.0.0.1', 0))
                serve(store, listener)
        finally:
            store.close()
    except (RuntimeError, OSError) as exc:
        print(f'serve: {exc}', file=sys.stderr)
        return 1
    return 0


def worker(endpoint):
    with connect(endpoint) as client:
        emit({'connected': True})
        for line in sys.stdin.buffer:
            start = time.monotonic_ns()
            client.frames.send(line)
            reply = client.frames.read(RESPONSE, COMMAND_SECONDS + SEND_SECONDS + 1)
            elapsed = time.monotonic_ns() - start
            if reply is None:
                raise EOFError('service closed before replying to workload request')
            emit({'reply': decode(reply), 'elapsed_ns': elapsed})


if __name__ == '__main__':
    if sys.argv[1] == 'serve':
        root, transport, address, phase, lifetime, hold = sys.argv[2:]
        raise SystemExit(server(root, transport, address, phase, float(lifetime), float(hold)))
    worker(json.loads(sys.argv[2]))
