"""Deterministic mixed workload driven through four independent client PIDs."""
import contextlib
import hashlib
import json
import math
import random
import signal
import time

from tests.processes import Service, Worker, ok

SEED = 58163


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode('ascii')


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def expected(graph, op, node, direction, labels=None, max_hops=None, target=None):
    """Independent exhaustive enumeration over an immutable edge set."""
    def adjacent(vertex):
        for src, tag, dst in graph:
            if labels is not None and tag not in labels:
                continue
            if direction == 'out' and src == vertex:
                yield dst, [src, tag, dst]
            if direction == 'in' and dst == vertex:
                yield src, [src, tag, dst]

    if op == 'neighbors':
        return [edge for _, edge in sorted(adjacent(node), key=lambda item: (item[0], item[1][1]))]
    paths = []

    def visit(nodes, edges):
        if edges and (target is None or nodes[-1] == target):
            paths.append({'nodes': nodes, 'edges': edges})
        if len(edges) < max_hops:
            for next_node, edge in adjacent(nodes[-1]):
                if next_node not in nodes:
                    visit(nodes + [next_node], edges + [edge])

    visit([node], [])
    paths.sort(key=lambda path: (len(path['edges']), list(zip(path['nodes'][1:], (e[1] for e in path['edges'])))))
    return paths


def make_plan():
    rng = random.Random(SEED)
    edges = []
    for group in range(64):
        a, b, c, d, e = range(group * 8, group * 8 + 5)
        edges.extend([[a, 'p', b], [a, 'q', b], [a, 'p', c], [b, 'middle', d],
                      [c, 'q', d], [d, 'p', e], [e, 'p', a], [b, 'loop', b]])
    rng.shuffle(edges)
    waves = []
    for group in rng.sample(range(64), 8):
        a, b, c, d, e = range(group * 8, group * 8 + 5)
        for delta, edit in enumerate(('remove', 'add')):
            waves.append({
                'first': [edit, [[b, 'middle', d], [c, 'q', d], [a, 'q', b], [b, 'loop', b]]],
                'conflict': ['add', [[b, 'middle', d], [b, 'loser', c], [a, 'loser', d], [e, 'loser', b]]],
                'second': ['add', [[b, f'x{delta}', e], [d, f'x{delta}', c],
                                   [c, f'x{delta}', a], [e, f'x{delta}', b]]],
                'queries': [dict(op='neighbors', node=b, direction='out'),
                            dict(op='neighbors', node=d, direction='in'),
                            dict(op='paths', node=a, direction='out', max_hops=4),
                            dict(op='paths', node=e, direction='in', max_hops=4)],
            })
    return {'seed': SEED, 'preload': edges, 'preload_chunk': 64, 'waves': waves,
            'schedule': ['pin old reader and stage both writers on old version',
                         'commit winner and pin second reader', 'run first two queries on each reader',
                         'assert losing commit then retry independent batch', 'collect with both pins',
                         'run last two queries on each reader', 'release readers then collect']}


def apply(graph, batch):
    op, edges = batch
    edited = set(map(tuple, edges))
    return graph | edited if op == 'add' else graph - edited


def stage(client, batch):
    op, edges = batch
    ok(client, op, edges=edges)


def batch(client, edits):
    ok(client, 'begin', write=True)
    stage(client, edits)
    return ok(client, 'commit')['version']


@contextlib.contextmanager
def watchdog():
    def expired(*_):
        raise TimeoutError('mixed phase exceeded 120 seconds')

    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, 120)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def run_round(root, plan, transport, log, *, extra_checks=False):
    counts = dict(batches=0, conflicts=0, queries=0, collections=0, reclaimed=0)
    graph = set()
    version = 0
    samples = []
    results = []
    phase = 'startup'
    startup_start = time.monotonic_ns()
    service = Service(root, transport=transport, log=log)
    try:
        with service, service.client() as control, contextlib.ExitStack() as stack:
            phase = 'preload'
            prep_start = time.monotonic_ns()
            startup_ns = prep_start - startup_start
            for offset in range(0, len(plan['preload']), plan['preload_chunk']):
                edits = ('add', plan['preload'][offset:offset + plan['preload_chunk']])
                version += 1
                assert batch(control, edits) == version
                graph = apply(graph, edits)
            assert len(graph) == 512
            readers = [stack.enter_context(Worker(service.endpoint).running(log)) for _ in range(2)]
            writer, rival = [stack.enter_context(Worker(service.endpoint).running(log)) for _ in range(2)]
            preparation_ns = time.monotonic_ns() - prep_start

            def read_queries(queries, clients, graphs, count=True):
                for reader, snapshot in zip(clients, graphs):
                    for query in queries:
                        reader.send(**query)
                        response, ns = reader.recv()
                        wanted = expected(snapshot, **query)
                        assert response == {'ok': True, 'result': wanted}, (query, wanted, response)
                        if count:
                            samples.append(ns)
                            results.append(response['result'])
                            counts['queries'] += 1

            def collect(floor):
                result = ok(control, 'collect')
                assert result['floor'] == floor, result
                assert result['count'] == result['forward'] == result['reverse'], result
                counts['collections'] += 1
                counts['reclaimed'] += result['count']
                return result['count']

            with watchdog():
                start = time.monotonic_ns()
                for wave_number, wave in enumerate(plan['waves']):
                    phase = f'wave {wave_number + 1}: start barrier'
                    base = version
                    for client, writable in ((readers[0], False), (writer, True), (rival, True)):
                        client.send('begin', write=writable)
                    for client in (readers[0], writer, rival):
                        reply, _ = client.recv()
                        assert reply == {'ok': True, 'result': {'version': base}}, reply
                    for client, key in ((writer, 'first'), (rival, 'conflict')):
                        op, edges = wave[key]
                        client.send(op, edges=edges)
                    for client in (writer, rival):
                        reply, _ = client.recv()
                        assert reply == {'ok': True, 'result': {'staged': 4}}, reply
                    phase = f'wave {wave_number + 1}: first commit and second pin'
                    old = graph
                    version += 1
                    assert ok(writer, 'commit') == {'version': version, 'changed': True}
                    counts['batches'] += 1
                    assert ok(readers[1], 'begin', write=False) == {'version': version}
                    middle = graph = apply(graph, wave['first'])
                    read_queries(wave['queries'][:2], readers, (old, middle))
                    phase = f'wave {wave_number + 1}: conflict and independent commit'
                    reply = rival.request('commit')
                    assert reply['ok'] is False and reply['error']['code'] == 'WRITE_CONFLICT', reply
                    counts['conflicts'] += 1
                    version += 1
                    assert batch(rival, wave['second']) == version
                    graph = apply(graph, wave['second'])
                    counts['batches'] += 1
                    phase = f'wave {wave_number + 1}: pinned collection and historical queries'
                    assert collect(base) == 0
                    read_queries(wave['queries'][2:], readers, (old, middle))
                    if extra_checks:
                        read_queries(wave['queries'][:2], readers, (old, middle), count=False)
                        assert ok(control, 'begin', write=False)['version'] == version
                        read_queries(wave['queries'], (ControlAdapter(control),), (graph,), count=False)
                        ok(control, 'abort')
                    ok(readers[1], 'abort')
                    if extra_checks:
                        protected = ok(control, 'collect')
                        assert protected == dict(count=0, floor=base, forward=0, reverse=0), protected
                        read_queries(wave['queries'], readers[:1], (old,), count=False)
                    ok(readers[0], 'abort')
                    phase = f'wave {wave_number + 1}: unpinned collection'
                    assert collect(version) == (4 if wave['first'][0] == 'remove' else 0)
                elapsed_ns = time.monotonic_ns() - start
            assert counts == dict(batches=32, conflicts=16, queries=128, collections=32, reclaimed=32), counts
            assert ok(control, 'status')['version'] == version == 40
            finish_start = time.monotonic_ns()
        teardown_ns = time.monotonic_ns() - finish_start
        assert service.child.proc.returncode == 0
    except BaseException as exc:
        raise RuntimeError(f'workload failure during {phase}: {exc}') from exc
    return dict(counts=counts, service_pid=service.child.proc.pid, mixed_ns=elapsed_ns,
                startup_ns=startup_ns, preparation_ns=preparation_ns, teardown_ns=teardown_ns,
                query_p95_ns=sorted(samples)[math.ceil(len(samples) * 0.95) - 1],
                query_samples_ns=samples, result_sha256=digest(results), raw_service_rss=service.child.rss)


class ControlAdapter:
    def __init__(self, client):
        self.client = client

    def send(self, **query):
        self.reply = self.client.request(**query)

    def recv(self):
        return self.reply, None
