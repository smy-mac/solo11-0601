"""Strict JSON Lines framing and transaction dispatch."""
import json
import socket
import time

from .store import Fault, LABEL, remaining

FRAME = 32 * 1024
RESPONSE = 1024 * 1024
COMMAND_SECONDS = 5
SEND_SECONDS = 5
IDLE_SECONDS = 30


def encode(value):
    return json.dumps(value, separators=(',', ':'), allow_nan=False).encode('ascii') + b'\n'


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate key')
        result[key] = value
    return result


def invalid_constant(value):
    raise ValueError(f'invalid JSON constant: {value}')


def decode(data):
    return json.loads(data.decode('utf-8'), object_pairs_hook=unique, parse_constant=invalid_constant)


class Frames:
    def __init__(self, sock):
        self.sock = sock
        self.pending = bytearray()

    def read(self, limit, seconds):
        deadline = time.monotonic() + seconds
        while True:
            newline = self.pending.find(b'\n')
            if newline >= 0:
                if newline >= limit:
                    raise OSError('oversized frame')
                line = bytes(self.pending[:newline])
                del self.pending[:newline + 1]
                return line
            if len(self.pending) >= limit:
                raise OSError('oversized frame')
            self.sock.settimeout(remaining(deadline))
            data = self.sock.recv(min(8192, limit - len(self.pending)))
            if not data:
                if self.pending:
                    raise OSError('incomplete frame')
                return None
            self.pending.extend(data)

    def send(self, data):
        self.sock.settimeout(SEND_SECONDS)
        self.sock.sendall(data)


def bad(message):
    raise Fault('BAD_INPUT', message)


def node(value):
    if type(value) is not int or not 0 <= value <= 2**31 - 1:
        bad('invalid node')
    return value


def label(value):
    if not isinstance(value, str) or not LABEL.fullmatch(value):
        bad('invalid label')
    return value


REQUIRED = {
    'begin': {'write'}, 'add': {'edges'}, 'remove': {'edges'},
    'neighbors': {'node', 'direction'}, 'paths': {'node', 'direction', 'max_hops'},
    'reconcile_register': {'node', 'direction', 'max_hops'},
    'reconcile_diff': set(), 'reconcile_end': set(),
    'reconcile_begin': set(),
    'commit': set(), 'abort': set(), 'collect': set(), 'status': set(),
}
OPTIONAL = {'neighbors': {'labels'}, 'paths': {'labels', 'target'},
            'reconcile_register': {'labels', 'target'}}


def validate(data):
    try:
        request = decode(data)
    except (ValueError, RecursionError) as exc:
        raise Fault('BAD_INPUT', 'invalid UTF-8 JSON object') from exc
    if not isinstance(request, dict):
        bad('object required')
    op = request.pop('op', None)
    if not isinstance(op, str) or op not in REQUIRED:
        bad('unknown operation')
    fields = request.keys()
    if not REQUIRED[op] <= fields <= REQUIRED[op] | OPTIONAL.get(op, set()):
        bad('invalid request fields')
    if op == 'begin':
        if type(request['write']) is not bool:
            bad('write must be boolean')
        return op, request['write']
    if op in ('add', 'remove'):
        edges = request['edges']
        if not isinstance(edges, list):
            bad('edge batch must be an array')
        batch = set()
        for edge in edges:
            if not isinstance(edge, list) or len(edge) != 3:
                bad('edge must be [src,label,dst]')
            batch.add((node(edge[0]), label(edge[1]), node(edge[2])))
        if len(batch) > 64:
            raise Fault('LIMIT', 'edit identity budget exceeded')
        return op, sorted(batch)
    if op in ('neighbors', 'paths', 'reconcile_register'):
        start = node(request['node'])
        direction = request['direction']
        if direction not in ('out', 'in'):
            bad('direction must be out or in')
        labels = None
        if 'labels' in request:
            if not isinstance(request['labels'], list):
                bad('labels must be an array')
            labels = {label(value) for value in request['labels']}
        hops = request.get('max_hops')
        if op in ('paths', 'reconcile_register') and (type(hops) is not int or not 1 <= hops <= 6):
            bad('max_hops must be between 1 and 6')
        target = node(request['target']) if 'target' in request else None
        if op in ('neighbors', 'paths', 'reconcile_register'):
            return op, (start, direction, labels, hops, target)
    return op, None


def error(code, message):
    return {'ok': False, 'error': {'code': code, 'message': message}}


class Session:
    def __init__(self, store):
        self.store = store
        self.view = None
        self.reconciliation = None

    def close(self):
        self.close_view()
        if self.reconciliation is not None:
            self.store.close_reconciliation(self.reconciliation)
            self.reconciliation = None

    def close_view(self):
        if self.view is not None:
            self.store.release(self.view)
            self.view = None

    def execute(self, data):
        deadline = time.monotonic() + COMMAND_SECONDS
        try:
            op, args = validate(data)
            result = self.dispatch(op, args, deadline)
            frame = encode({'ok': True, 'result': result})
            if len(frame) > RESPONSE:
                raise Fault('LIMIT', 'response byte budget exceeded')
            return frame
        except Fault as exc:
            return encode(error(exc.code, str(exc)))
        except Exception as exc:  # Defensive: never drop a frame without a structured reply.
            return encode(error('STORAGE', f'internal failure: {exc!r}'))

    def dispatch(self, op, args, deadline):
        if op == 'status':
            return self.store.status(deadline)
        if op == 'collect':
            return self.store.collect(deadline)
        if op == 'reconcile_begin':
            if self.reconciliation is not None:
                raise Fault('TX_STATE', 'reconciliation already active')
            self.reconciliation = self.store.open_reconciliation()
            return {}
        if op == 'reconcile_register':
            if self.reconciliation is None:
                raise Fault('TX_STATE', 'reconciliation not started on this connection')
            try:
                return self.store.reconcile_register(self.reconciliation, args, deadline)
            except Fault as exc:
                if exc.code == 'EXPIRED':
                    self.reconciliation = None
                raise
        if op in ('reconcile_diff', 'reconcile_end'):
            if self.reconciliation is None:
                raise Fault('TX_STATE', 'reconciliation not started on this connection')
            try:
                if op == 'reconcile_end':
                    self.store.reconcile_end(self.reconciliation)
                    return {}
                try:
                    return self.store.reconcile_diff(self.reconciliation, deadline)
                except Fault as exc:
                    if exc.code == 'EXPIRED':
                        self.reconciliation = None
                    raise
            finally:
                if op == 'reconcile_end':
                    self.reconciliation = None
        if op == 'begin' and self.view is None:
            self.view = self.store.begin(args, deadline)
            return {'version': self.view.version}
        try:
            with self.store.use(self.view):
                if op == 'begin':
                    raise Fault('TX_STATE', 'transaction already active')
                if op in ('add', 'remove'):
                    if not self.view.write:
                        raise Fault('TX_STATE', 'write transaction required')
                    if len(self.view.edits.keys() | set(args)) > 64:
                        raise Fault('LIMIT', 'edit identity budget exceeded')
                    self.view.edits.update(dict.fromkeys(args, op == 'add'))
                    return {'staged': len(self.view.edits)}
                if op in ('neighbors', 'paths'):
                    return self.store.query(self.view, args, deadline)
                if op == 'abort':
                    self.close_view()
                    return {}
                if op == 'commit':
                    try:
                        return self.store.commit(self.view, deadline)
                    finally:
                        self.close_view()
        except Fault as exc:
            if exc.code == 'EXPIRED':
                self.close_view()
            raise


class Client:
    def __init__(self, sock):
        self.sock = sock
        self.frames = Frames(sock)

    @classmethod
    def tcp(cls, port):
        return cls(socket.create_connection(('127.0.0.1', port), timeout=5))

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self.sock.close()

    def exchange(self, data):
        try:
            is_commit = validate(data)[0] == 'commit'
        except Fault:
            is_commit = False
        try:
            self.frames.send(data)
            reply = self.frames.read(RESPONSE, COMMAND_SECONDS + SEND_SECONDS + 1)
            if reply is None:
                raise OSError('connection closed before response')
            return decode(reply)
        except (OSError, Fault, ValueError):
            self.close()
            if is_commit:
                return error('COMMIT_UNKNOWN', 'commit reply lost; inspect state before issuing new edits')
            return error('CONNECTION', 'connection failed before response')

    def request(self, op, **fields):
        return self.exchange(encode(dict(op=op, **fields)))
