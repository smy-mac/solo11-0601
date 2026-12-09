"""Subprocess controllers for integration tests and measurements."""
import contextlib
import errno
import json
import os
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

from snapshot_adjacency_store.protocol import Client, decode, encode
from tests.pair_transport import PairSocket, new_connection

INTERPRETER = sys.executable or os.readlink('/proc/self/exe')
COMMAND = [INTERPRETER, '-B']


def choose_transport():
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(('127.0.0.1', 0))
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EPERM, errno.EAFNOSUPPORT):
            raise
        return 'socketpair'
    return 'tcp'


def connect(endpoint):
    if type(endpoint) is int:
        return Client.tcp(endpoint)
    return Client(PairSocket(fileno=int(endpoint)))


def ok(client, op, **fields):
    reply = client.request(op, **fields)
    if reply.get('ok') is not True:
        raise AssertionError((op, reply))
    return reply['result']


class Child:
    def __init__(self, command, *, stdin=subprocess.DEVNULL, direct=False, pass_fds=()):
        self.stderr = tempfile.TemporaryFile()
        self.command = command
        self.direct = direct
        try:
            self.proc = subprocess.Popen(command, stdin=stdin, stdout=subprocess.PIPE,
                                         stderr=self.stderr, bufsize=0, pass_fds=pass_fds)
        except BaseException:
            self.stderr.close()
            raise
        self.buffer = bytearray()
        self.transcript = bytearray()
        self.rss = None

    def read(self, timeout=12):
        deadline = time.monotonic() + timeout
        while b'\n' not in self.buffer:
            if not select.select([self.proc.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise TimeoutError(f'waiting for output from PID {self.proc.pid}: {self.command}')
            data = os.read(self.proc.stdout.fileno(), 65536)
            if not data:
                raise EOFError(f'PID {self.proc.pid} closed output: {self.command}')
            self.buffer.extend(data)
        line, _, rest = self.buffer.partition(b'\n')
        self.buffer = rest
        self.transcript.extend(line + b'\n')
        return decode(line)

    def exit(self, sig=signal.SIGTERM, timeout=12):
        if self.proc.returncode is not None:
            return self.proc.returncode
        if sig is not None:
            try:
                os.kill(self.proc.pid, sig)
            except ProcessLookupError:
                pass
        deadline = time.monotonic() + timeout
        while True:
            pid, status, usage = os.wait4(self.proc.pid, os.WNOHANG)
            if pid:
                self.proc.returncode = os.waitstatus_to_exitcode(status)
                if self.direct:
                    self.rss = usage.ru_maxrss
                return self.proc.returncode
            if time.monotonic() >= deadline:
                if sig != signal.SIGKILL:
                    os.kill(self.proc.pid, signal.SIGKILL)
                    self.exit(signal.SIGKILL)
                raise TimeoutError(f'waiting for PID {self.proc.pid} to exit: {self.command}')
            time.sleep(0.01)

    def close(self, *, log=None):
        try:
            self.exit()
        finally:
            output = bytes(self.transcript + self.buffer) + self.proc.stdout.read()
            self.stderr.seek(0)
            stderr = self.stderr.read()
            if log is not None:
                log.append(dict(command=self.command, pid=self.proc.pid, code=self.proc.returncode,
                                stdout=output.decode('utf-8', 'backslashreplace'),
                                stderr=stderr.decode('utf-8', 'backslashreplace')))
            else:
                print(json.dumps(dict(command=self.command, pid=self.proc.pid, code=self.proc.returncode,
                                      stdout=output.decode('utf-8', 'backslashreplace'),
                                      stderr=stderr.decode('utf-8', 'backslashreplace'))), flush=True)
            self.proc.stdout.close()
            if self.proc.stdin is not None:
                self.proc.stdin.close()
            self.stderr.close()


class Service:
    def __init__(self, root, *, transport=None, phase=None, lifetime=90, hold=0, log=None,
                 release_fifo=None):
        self.transport = transport or choose_transport()
        self.control = None
        self.release_fifo = release_fifo
        inherited = None
        if self.transport == 'socketpair':
            self.control, inherited = socket.socketpair()
            self.control.settimeout(5)
        self.log = log
        if self.transport == 'tcp' and phase is None and lifetime == 90 and not hold and not release_fifo:
            command = COMMAND + ['-m', 'snapshot_adjacency_store', 'serve', '--root', str(root), '--port', '0']
        else:
            command = COMMAND + ['-m', 'tests.fixture_process', 'serve', str(root), self.transport,
                                 str(inherited.fileno()) if inherited else '-', phase or '-', str(lifetime),
                                 str(hold), str(release_fifo) if release_fifo else '-']
        try:
            self.child = Child(command, direct=True, pass_fds=(inherited.fileno(),) if inherited else ())
        finally:
            if inherited is not None:
                inherited.close()

    def __enter__(self):
        try:
            ready = self.child.read()
            if ready.get('ready') is not True:
                raise AssertionError(ready)
            self.endpoint = ready['port'] if self.transport == 'tcp' else self.control
            return self
        except EOFError:
            self.child.exit(None)
            self.__exit__(None, None, None)
            raise
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *args):
        try:
            self.child.close(log=self.log)
        finally:
            if self.control is not None:
                self.control.close()

    def client(self):
        return Client(new_connection(self.control)) if self.control is not None else connect(self.endpoint)


def await_value(client, field, value, timeout=5):
    deadline = time.monotonic() + timeout
    while True:
        result = ok(client, 'status')
        if result[field] == value:
            return result
        if time.monotonic() >= deadline:
            raise AssertionError((field, value, result))
        time.sleep(0.01)


class Worker:
    def __init__(self, endpoint):
        sock = new_connection(endpoint) if isinstance(endpoint, socket.socket) else None
        try:
            address = str(sock.fileno()) if sock is not None else endpoint
            self.child = Child(COMMAND + ['-m', 'tests.fixture_process', 'client', json.dumps(address)],
                               stdin=subprocess.PIPE, pass_fds=(sock.fileno(),) if sock is not None else ())
        finally:
            if sock is not None:
                sock.close()

    def send(self, op, **fields):
        self.child.proc.stdin.write(encode(dict(op=op, **fields)))

    def recv(self):
        response = self.child.read()
        return response['reply'], response['elapsed_ns']

    def request(self, op, **fields):
        self.send(op, **fields)
        return self.recv()[0]

    @contextlib.contextmanager
    def running(self, log):
        try:
            self.child.read()
            yield self
        finally:
            # EOF lets the independent client shut down normally.
            self.child.proc.stdin.close()
            try:
                code = self.child.exit(None)
                if code:
                    raise AssertionError(f'worker exited {code}')
            finally:
                self.child.close(log=log)
