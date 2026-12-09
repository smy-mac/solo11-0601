"""Deterministic acceptance workload with a handoff held pending across a restart.

The first service preloads the seed-58163 graph and stages the two chain edges as a
handoff, then exits. A second service on the same directory runs the same sixteen
mixed waves as ``workload.run_round`` while the handoff stays pending; its edges must
never appear in any ordinary view and the graph must still reach version 40.
"""
import contextlib

from tests.processes import Service, Worker, ok
from tests.workload import apply, batch, expected, watchdog

HANDOFF_EDGES = [[9000, 'p', 9001], [9001, 'p', 9002]]


def preload(service, plan):
    """Load the 512 seed edges in durable chunks; returns (graph, version)."""
    graph = set()
    version = 0
    with service.client() as control:
        for offset in range(0, len(plan['preload']), plan['preload_chunk']):
            edits = ('add', plan['preload'][offset:offset + plan['preload_chunk']])
            version += 1
            assert batch(control, edits) == version
            graph = apply(graph, edits)
    assert len(graph) == 512
    return graph, version


def stage_handoff(service, base=0):
    with service.client() as origin:
        assert ok(origin, 'begin', write=True)['version'] == base
        assert ok(origin, 'add', edges=HANDOFF_EDGES)['staged'] == 2
        reply = ok(origin, 'handoff')
        assert reply['version'] == base and reply['id'] >= 1, reply
        return reply['id']


def assert_handoff_invisible(client):
    ok(client, 'begin', write=False)
    for node, direction in ((9000, 'out'), (9001, 'in'), (9001, 'out'), (9002, 'in')):
        assert ok(client, 'neighbors', node=node, direction=direction) == []
    assert ok(client, 'paths', node=9000, direction='out', max_hops=2, target=9002) == []
    ok(client, 'abort')


def run_handoff_round(root, plan, transport, log, *, events):
    """Preload + handoff on one process; full mixed workload after a restart."""
    counts = dict(batches=0, conflicts=0, queries=0, collections=0, reclaimed=0)
    graph = set()
    version = 0
    phase = 'startup'

    service = Service(root, transport=transport, log=log)
    try:
        with service:
            graph, version = preload(service, plan)
            phase = 'handoff staging'
            identifier = stage_handoff(service, base=version)
            events.append(('handoff_staged', identifier, version))
            with service.client() as control:
                assert_handoff_invisible(control)
                assert ok(control, 'status')['handoffs_pending'] == 1
    except BaseException as exc:
        raise RuntimeError(f'handoff workload failure during {phase}: {exc}') from exc

    # Restart on the same directory; the handoff survives without an active connection.
    base_version = version
    service = Service(root, transport=transport, log=log)
    try:
        with service, service.client() as control, contextlib.ExitStack() as stack:
            phase = 'restart fetch'
            fetched = ok(control, 'handoff_fetch', id=identifier)
            assert fetched['state'] == 'pending' and fetched['version'] == base_version, fetched
            events.append(('handoff_fetched_after_restart', identifier, ok(control, 'status')['version']))
            assert_handoff_invisible(control)

            readers = [stack.enter_context(Worker(service.endpoint).running(log)) for _ in range(2)]
            writer, rival = [stack.enter_context(Worker(service.endpoint).running(log)) for _ in range(2)]

            def read_queries(queries, clients, graphs, count=True):
                for reader, snapshot in zip(clients, graphs):
                    for query in queries:
                        reader.send(**query)
                        response, _ = reader.recv()
                        wanted = expected(snapshot, **query)
                        assert response == {'ok': True, 'result': wanted}, (query, wanted, response)
                        if count:
                            counts['queries'] += 1

            def collect(floor):
                result = ok(control, 'collect')
                assert result['floor'] == floor, result
                assert result['count'] == result['forward'] == result['reverse'], result
                counts['collections'] += 1
                counts['reclaimed'] += result['count']
                return result['count']

            with watchdog():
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
                    ok(readers[1], 'abort')
                    ok(readers[0], 'abort')
                    phase = f'wave {wave_number + 1}: unpinned collection'
                    assert collect(version) == (4 if wave['first'][0] == 'remove' else 0)
                    # The pending handoff remains untouched and invisible every wave.
                    status = ok(control, 'status')
                    assert status['handoffs_pending'] == 1 and status['version'] == version, status
                    assert_handoff_invisible(control)
            assert counts == dict(batches=32, conflicts=16, queries=128, collections=32, reclaimed=32), counts
            phase = 'version 40 handoff invisibility'
            status = ok(control, 'status')
            assert status['version'] == version == 40, status
            assert status['handoffs_pending'] == 1, status
            assert_handoff_invisible(control)
            events.append(('workload_complete_at_version_40', identifier, version))
    except BaseException as exc:
        raise RuntimeError(f'handoff workload failure during {phase}: {exc}') from exc
    return dict(counts=counts, identifier=identifier, version=version, service_pid=service.child.proc.pid)
