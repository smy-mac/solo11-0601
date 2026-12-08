import argparse
import signal
import socket
import sys
import threading
import time

from .protocol import Client, FRAME, IDLE_SECONDS, Frames, Session, encode, error
from .store import Fault, Store


def serve(store, listener):
    """Run the connection loop on an already bound listener."""
    stop = threading.Event()
    guard = threading.Lock()
    workers = {}

    def shutdown(*_):
        stop.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, shutdown)

    def work(sock):
        session = Session(store)
        frames = Frames(sock)
        try:
            while not stop.is_set():
                line = frames.read(FRAME, IDLE_SECONDS)
                if line is None:
                    break
                frames.send(session.execute(line))
        except (OSError, Fault):
            pass
        finally:
            session.close()
            sock.close()
            with guard:
                del workers[sock]

    listener.listen(8)
    listener.settimeout(0.1)
    endpoint = listener.getsockname()
    print(encode({'ready': True, 'port': endpoint[1] if isinstance(endpoint, tuple) else None}).decode(), end='', flush=True)
    try:
        while not stop.is_set():
            with store.guard:
                store.prune(time.monotonic())
            try:
                sock, _ = listener.accept()
            except TimeoutError:
                continue
            with guard:
                if len(workers) >= 8:
                    try:
                        sock.setblocking(False)
                        sock.send(encode(error('LIMIT', 'connection limit reached')))
                    except OSError:
                        pass
                    finally:
                        sock.close()
                    continue
                thread = threading.Thread(target=work, args=(sock,))
                workers[sock] = thread
                thread.start()
    finally:
        with guard:
            pending = list(workers.items())
        for sock, _ in pending:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for _, thread in pending:
            thread.join()


def cli_client(port):
    with Client.tcp(port) as client:
        while line := sys.stdin.buffer.readline(FRAME + 1):
            if len(line) > FRAME or not line.endswith(b'\n'):
                print(encode(error('BAD_FRAME', 'oversized or unterminated input')).decode(), end='', flush=True)
                return 1
            reply = client.exchange(line)
            print(encode(reply).decode(), end='', flush=True)
            if client.sock.fileno() < 0:
                return 1
    return 0


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='mode', required=True)
    server = sub.add_parser('serve')
    server.add_argument('--root', required=True)
    server.add_argument('--port', type=int, required=True)
    client = sub.add_parser('client')
    client.add_argument('--port', type=int, required=True)
    args = parser.parse_args()
    try:
        if args.mode == 'client':
            return cli_client(args.port)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', args.port))
            store = Store(args.root)
            try:
                serve(store, listener)
            finally:
                store.close()
    except (RuntimeError, OSError, OverflowError) as exc:
        print(f'{args.mode}: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
