"""End-to-end acceptance scenario for the node-merge operation.

Drives the exact sequence from the merge acceptance spec:

* seed 58163 mixed preload (512 edges, 8 batches -> versions 1..8);
* ``(9000,p,i)`` and ``(i,q,9000)`` for i in 10000..10064 plus four special
  edges, packed in order into three <=64 batches -> version 11;
* a persistent version-11 read view;
* ``merge 9000 -> 9001`` held at the ``merge_plan`` fault barrier (relations
  checked, nothing written);
* the original 2-reader/2-writer workload runs 16 waves during the pause
  (32 durable batches, 16 whole-batch conflicts, 128 exact queries,
  32 collects) reaching version 43;
* one ordinary writer commits ``(9000,late,11000)`` and
  ``(11001,p,11002)`` in a single transaction before the barrier is released;
* after release the merge publishes exactly one version and callers check
  new/old views, paths, dedup and reclamation; crash replays and capacity
  atomicity live in the same module.

Process fault barriers and FIFO release exist only in tests.fixture_process;
the production CLI and JSON protocol have no fault instructions.
"""
import contextlib
import math
import os
import signal
import threading
import time
from pathlib import Path

from tests.processes import Service, Worker, await_value, ok
from tests.workload import apply, expected, make_plan

DUP = 9000
KEEP = 9001
I_LO = 10000
I_HI = 10064  # inclusive: 65 values per group
PIN_VERSION = 11
WAVE_TARGET_VERSION = 43
LATE_EDGES = [[DUP, 'late', 11000], [11001, 'p', 11002]]
INDEPENDENT_EDGE = [11001, 'p', 11002]
AFTER_EDGE = [12000, 'after', 12001]
NAMESPACE_NODES = [DUP, KEEP] + list(range(I_LO, I_HI + 1)) + [11000, 11001, 11002]
# Deterministic totals for the orchestrated scenario (derived from the plan).
MERGE_MOVED = 134          # 65 p-out + 65 q-in + 3 special 9000 edges + late edge
MERGE_TARGETS = 133        # the two t-cross edges collapse to one self-loop target
MERGE_NEW_IDENTITIES = 132  # one target (9001,p,10000) already exists live
WAVE_ENDED_INTERVALS = 32  # 8 remove waves x 4 preload identities
MERGE_ENDED_INTERVALS = MERGE_MOVED
TOTAL_DRAINED = WAVE_ENDED_INTERVALS + MERGE_ENDED_INTERVALS  # 166
FINAL_IDENTITIES = 844
FINAL_INTERVALS_AFTER_DRAIN = 710


def merge_extra_edges():
    """The 134 ordered edges added after the seed preload."""
    edges = [[DUP, 'p', i] for i in range(I_LO, I_HI + 1)]
    edges += [[i, 'q', DUP] for i in range(I_LO, I_HI + 1)]
    edges += [[DUP, 's', DUP], [DUP, 't', KEEP], [KEEP, 't', DUP], [KEEP, 'p', I_LO]]
    return edges


def chunks(sequence, size):
    for offset in range(0, len(sequence), size):
        yield sequence[offset:offset + size]


def merge_transform(graph, remove, keep):
    """Pure reference implementation of the server migration + identity dedup."""
    result = set()
    for src, label, dst in graph:
        if src == remove:
            src = keep
        if dst == remove:
            dst = keep
        result.add((src, label, dst))
    return result


@contextlib.contextmanager
def barrier_fifo(path):
    path = Path(path)
    if path.exists():
        path.unlink()
    os.mkfifo(path)
    try:
        yield path
    finally:
        with contextlib.suppress(FileNotFoundError):
            path.unlink()


def release_barrier(path):
    fd = os.open(str(path), os.O_WRONLY)
    try:
        os.write(fd, b'R')
    finally:
        os.close(fd)


class Timeline:
    def __init__(self):
        self.started = time.monotonic_ns()
        self.events = []

    def mark(self, kind, **fields):
        event = {'dt_ms': (time.monotonic_ns() - self.started) / 1e6, 'kind': kind}
        event.update(fields)
        self.events.append(event)
        return event

    def trace(self):
        return [f"+{e['dt_ms']:9.1f}ms {e['kind']}" for e in self.events]


def batch_commit(client, edits):
    """begin/add|remove/commit through any Client-like (Client or Worker)."""
    ok(client, 'begin', write=True)
    op, edges = edits
    ok(client, op, edges=edges)
    return ok(client, 'commit')['version']


def query_sweep(client, graph, nodes, timeline, view_label):
    checked = 0
    for node in nodes:
        for direction in ('out', 'in'):
            for labels in (None, []):
                fields = dict(node=node, direction=direction)
                if labels is not None:
                    fields['labels'] = labels
                reply = client.request('neighbors', **fields)
                wanted = expected(graph, 'neighbors', **fields)
                assert reply == {'ok': True, 'result': wanted}, (view_label, fields, wanted, reply)
                checked += 1
            for labels in (['p'], ['q'], ['t'], ['s'], ['late'], ['p', 'q']):
                fields = dict(node=node, direction=direction, labels=labels)
                reply = client.request('neighbors', **fields)
                wanted = expected(graph, 'neighbors', **fields)
                assert reply == {'ok': True, 'result': wanted}, (view_label, fields, wanted, reply)
                checked += 1
        for hops in (1, 2):
            for direction in ('out', 'in'):
                fields = dict(node=node, direction=direction, max_hops=hops)
                reply = client.request('paths', **fields)
                wanted = expected(graph, 'paths', **fields)
                assert reply == {'ok': True, 'result': wanted}, (view_label, fields, wanted, reply)
                checked += 1
    timeline.mark('query_sweep', view=view_label, checks=checked)
    return checked


def assert_chain_new(client):
    chain = ok(client, 'paths', node=I_LO, direction='out', max_hops=2, target=I_LO + 1)
    assert {'nodes': [I_LO, KEEP, I_LO + 1],
            'edges': [[I_LO, 'q', KEEP], [KEEP, 'p', I_LO + 1]]} in chain, chain
    chain_rev = ok(client, 'paths', node=I_LO + 1, direction='in', max_hops=2, target=I_LO)
    assert {'nodes': [I_LO + 1, KEEP, I_LO],
            'edges': [[KEEP, 'p', I_LO + 1], [I_LO, 'q', KEEP]]} in chain_rev, chain_rev


def assert_chain_old(client):
    chain = ok(client, 'paths', node=I_LO, direction='out', max_hops=2, target=I_LO + 1)
    assert {'nodes': [I_LO, DUP, I_LO + 1],
            'edges': [[I_LO, 'q', DUP], [DUP, 'p', I_LO + 1]]} in chain, chain
    chain_rev = ok(client, 'paths', node=I_LO + 1, direction='in', max_hops=2, target=I_LO)
    assert {'nodes': [I_LO + 1, DUP, I_LO],
            'edges': [[DUP, 'p', I_LO + 1], [I_LO, 'q', DUP]]} in chain_rev, chain_rev


def run_wave_load(plan, *, version, graph, control, readers, writer, rival, timeline):
    """The exact 16-wave mixed load; the external v11 pin forces collect floor 11."""
    counts = dict(batches=0, conflicts=0, queries=0, collections=0)
    samples = []
    for wave_number, wave in enumerate(plan['waves']):
        base = version
        for client, writable in ((readers[0], False), (writer, True), (rival, True)):
            client.send('begin', write=writable)
        for client in (readers[0], writer, rival):
            reply, _ = client.recv()
            assert reply == {'ok': True, 'result': {'version': base}}, (wave_number, base, reply)
        for client, key in ((writer, 'first'), (rival, 'conflict')):
            op, edges = wave[key]
            client.send(op, edges=edges)
        for client in (writer, rival):
            reply, _ = client.recv()
            assert reply == {'ok': True, 'result': {'staged': 4}}, reply
        old_graph = graph
        version += 1
        commit_reply = writer.request('commit')
        assert commit_reply == {'ok': True,
                                'result': {'version': version, 'changed': True}}, commit_reply
        counts['batches'] += 1
        second_begin = readers[1].request('begin', write=False)
        assert second_begin == {'ok': True, 'result': {'version': version}}, second_begin
        middle = graph = apply(graph, wave['first'])

        def read_queries(queries, snapshots):
            for reader, snapshot in zip((readers[0], readers[1]), snapshots):
                for query in queries:
                    reader.send(**query)
                    reply, ns = reader.recv()
                    wanted = expected(snapshot, **query)
                    assert reply == {'ok': True, 'result': wanted}, (query, wanted, reply)
                    counts['queries'] += 1
                    samples.append(ns)

        read_queries(wave['queries'][:2], (old_graph, middle))
        conflict_reply = rival.request('commit')
        assert conflict_reply['ok'] is False and conflict_reply['error']['code'] == 'WRITE_CONFLICT', \
            conflict_reply
        counts['conflicts'] += 1
        version += 1
        retry_version = batch_commit(rival, wave['second'])
        assert retry_version == version, (retry_version, version)
        graph = apply(graph, wave['second'])
        counts['batches'] += 1
        collect_one = ok(control, 'collect')
        assert collect_one['count'] == collect_one['forward'] == collect_one['reverse'] == 0, collect_one
        assert collect_one['floor'] == PIN_VERSION, collect_one
        counts['collections'] += 1
        read_queries(wave['queries'][2:], (old_graph, middle))
        assert ok(readers[1], 'abort') == {}
        assert ok(readers[0], 'abort') == {}
        collect_two = ok(control, 'collect')
        assert collect_two['count'] == collect_two['forward'] == collect_two['reverse'] == 0, collect_two
        assert collect_two['floor'] == PIN_VERSION, collect_two
        counts['collections'] += 1
        timeline.mark('wave', wave=wave_number + 1, version=version,
                      remove=wave['first'][0] == 'remove')
    assert counts == dict(batches=32, conflicts=16, queries=128, collections=32), counts
    assert version == WAVE_TARGET_VERSION == 43, version
    status = ok(control, 'status')
    assert status['version'] == 43, status
    timeline.mark('waves_done', counts=counts)
    p95 = sorted(samples)[math.ceil(len(samples) * 0.95) - 1] if samples else 0
    return version, graph, counts, p95


def prepare_load(root, plan, transport, log, phase, fifo_path=None, timeline=None):
    """Seed to v11, pin it, arm the merge barrier, run waves and the late tx.

    The merge call is left blocked at the first ``merge_plan`` barrier. Returns
    a state dict; the caller drives release/kill and must call ``close_state``.
    """
    timeline = timeline or Timeline()
    service = Service(root, transport=transport, phase=phase,
                      release_fifo=str(fifo_path) if fifo_path else None, log=log)
    service.__enter__()
    control = service.client()
    graph = set()
    version = 0
    for offset in range(0, len(plan['preload']), 64):
        edits = ('add', plan['preload'][offset:offset + 64])
        version += 1
        assert batch_commit(control, edits) == version
        graph = apply(graph, edits)
    assert len(graph) == 512 and version == 8
    for chunk in chunks(merge_extra_edges(), 64):
        version += 1
        assert batch_commit(control, ('add', chunk)) == version
        graph = apply(graph, ('add', chunk))
    assert version == PIN_VERSION == 11
    g11 = set(graph)
    timeline.mark('setup_done', version=version, graph=len(graph))

    pin = service.client()
    assert pin.request('begin', write=False) == {'ok': True, 'result': {'version': PIN_VERSION}}
    timeline.mark('pin_v11')

    merge_client = service.client()
    merge_box = {}

    def call_merge():
        merge_box['reply'] = merge_client.request('merge', remove=DUP, keep=KEEP)

    merge_thread = threading.Thread(target=call_merge, name='merge-call', daemon=True)
    merge_thread.start()
    barrier = service.child.read(timeout=30)
    assert barrier == {'barrier': 'merge_plan', 'pid': service.child.proc.pid}, barrier
    barrier_ns = time.monotonic_ns()
    timeline.mark('barrier_merge_plan')

    workers_stack = contextlib.ExitStack()
    readers = [workers_stack.enter_context(Worker(service.endpoint).running(log)) for _ in range(2)]
    writer, rival = [workers_stack.enter_context(Worker(service.endpoint).running(log)) for _ in range(2)]
    version, graph, counts, p95 = run_wave_load(
        plan, version=version, graph=graph, control=control,
        readers=readers, writer=writer, rival=rival, timeline=timeline)

    late = service.client()
    assert late.request('begin', write=True) == {'ok': True, 'result': {'version': WAVE_TARGET_VERSION}}
    assert late.request('add', edges=LATE_EDGES) == {'ok': True, 'result': {'staged': 2}}
    late_reply = late.request('commit')
    timeline.mark('late_commit_reply', reply=late_reply)
    assert late_reply['ok'] is True, late_reply
    assert late_reply['result'] == {'version': 44, 'changed': True}, late_reply
    graph = apply(graph, ('add', LATE_EDGES))
    timeline.mark('foreground_load_complete', version=44)
    return dict(service=service, control=control, pin=pin, merge_client=merge_client,
                merge_box=merge_box, merge_thread=merge_thread, workers_stack=workers_stack,
                late=late, timeline=timeline, graph=graph, g11=g11, counts=counts, p95=p95,
                barrier_ns=barrier_ns, late_reply=late_reply, root=Path(root))


def close_state(state, *, kill_sig=None):
    if kill_sig is not None:
        code = state['service'].child.exit(signal.SIGKILL)
        state['killed_code'] = code
    with contextlib.suppress(Exception):
        state['workers_stack'].close()
    for key in ('late', 'merge_client', 'pin', 'control'):
        client = state.get(key)
        if client is not None:
            with contextlib.suppress(Exception):
                client.close()
    if kill_sig is None:
        state['service'].__exit__(None, None, None)
    else:
        # Reap/log the already-killed child through the normal close path.
        with contextlib.suppress(Exception):
            state['service'].__exit__(None, None, None)
    thread = state['merge_thread']
    thread.join(timeout=10)


def drain_collect(control, timeline=None):
    drain = []
    reclaimed = 0
    while True:
        cr = ok(control, 'collect')
        drain.append(cr)
        reclaimed += cr['count']
        if cr['count'] == 0:
            break
        assert cr['forward'] == cr['reverse'] == cr['count'], cr
    if timeline is not None:
        timeline.mark('collect_drained', batches=[c['count'] for c in drain], reclaimed=reclaimed)
    return drain, reclaimed


def run_merge_drill(root, plan, transport, log, round_index=0):
    """One warmup/formal drill round: controlled pause, load, release, verify."""
    root = Path(root)
    root.parent.mkdir(parents=True, exist_ok=True)
    timeline = Timeline()
    record = {'round': round_index, 'root': str(root), 'events': timeline.events, 'checks': []}
    fifo_path = root.parent / f'merge-release-{round_index}.fifo'
    with barrier_fifo(fifo_path):
        state = prepare_load(root, plan, transport, log, 'merge_plan', fifo_path, timeline)
        try:
            record['service_pid'] = state['service'].child.proc.pid
            record['workload_counts'] = state['counts']
            record['query_p95_ns'] = state['p95']
            last_fg_ns = time.monotonic_ns()
            release_barrier(fifo_path)
            release_ns = time.monotonic_ns()
            timeline.mark('barrier_released')
            state['merge_thread'].join(timeout=20)
            assert not state['merge_thread'].is_alive(), 'merge did not return after release'
            merge_reply = state['merge_box']['reply']
            merge_ns = time.monotonic_ns()
            timeline.mark('merge_reply', reply=merge_reply)
            assert merge_reply['ok'] is True, merge_reply
            mres = merge_reply['result']
            merge_version = mres['version']
            assert merge_version == 45 and mres['changed'] is True, mres
            assert (mres['moved'], mres['targets'], mres['added_identities'],
                    mres['added_intervals'], mres['dedup']) == (
                MERGE_MOVED, MERGE_TARGETS, MERGE_NEW_IDENTITIES, MERGE_NEW_IDENTITIES, 2), mres
            gmerged = merge_transform(state['graph'], DUP, KEEP)
            record['ordering'] = {
                'barrier_to_release_ms': (release_ns - state['barrier_ns']) / 1e6,
                'release_to_merge_reply_ms': (merge_ns - release_ns) / 1e6,
                'foreground_before_release': last_fg_ns <= release_ns,
                'merge_reply_after_release': release_ns < merge_ns,
            }
            assert record['ordering']['foreground_before_release']
            assert record['ordering']['merge_reply_after_release']

            state['workers_stack'].close()
            state['workers_stack'] = None
            state['late'].close()
            state['late'] = None
            state['merge_client'].close()
            state['merge_client'] = None

            pin, control = state['pin'], state['control']
            began = control.request('begin', write=False)
            assert began == {'ok': True, 'result': {'version': merge_version}}, began
            query_sweep(control, gmerged, NAMESPACE_NODES, timeline, 'new')
            # Key assertions on the already-open new-view session.
            assert ok(control, 'neighbors', node=DUP, direction='out') == []
            assert ok(control, 'neighbors', node=DUP, direction='in') == []
            assert ok(control, 'neighbors', node=KEEP, direction='out', labels=['s']) == [[KEEP, 's', KEEP]]
            assert ok(control, 'neighbors', node=KEEP, direction='out', labels=['t']) == [[KEEP, 't', KEEP]]
            p10000 = ok(control, 'neighbors', node=KEEP, direction='out', labels=['p'])
            assert [e for e in p10000 if e[2] == I_LO] == [[KEEP, 'p', I_LO]], p10000
            assert ok(control, 'neighbors', node=KEEP, direction='out', labels=['late']) == [[KEEP, 'late', 11000]]
            assert ok(control, 'neighbors', node=11001, direction='out') == [INDEPENDENT_EDGE]
            assert_chain_new(control)
            assert ok(control, 'commit') == {'version': merge_version, 'changed': False}
            timeline.mark('new_view_assertions')

            query_sweep(pin, state['g11'], NAMESPACE_NODES, timeline, 'old-v11')
            assert ok(pin, 'neighbors', node=DUP, direction='out', labels=['t']) == [[DUP, 't', KEEP]]
            assert ok(pin, 'neighbors', node=DUP, direction='in', labels=['t']) == [[KEEP, 't', DUP]]
            assert_chain_old(pin)
            timeline.mark('old_view_assertions')

            protected = ok(control, 'collect')
            assert protected == {'count': 0, 'forward': 0, 'reverse': 0, 'floor': PIN_VERSION}, protected
            assert_chain_old(pin)
            timeline.mark('collect_under_pin', result=protected)

            assert ok(pin, 'abort') == {}
            pin.close()
            state['pin'] = None
            await_value(control, 'active_views', 0, timeout=10)
            timeline.mark('pin_released')

            drain, reclaimed = drain_collect(control, timeline)
            assert [c['count'] for c in drain] == [128, 38, 0], drain
            assert reclaimed == TOTAL_DRAINED, reclaimed

            final_status = ok(control, 'status')
            assert final_status['version'] == 45, final_status
            assert final_status['identities'] == FINAL_IDENTITIES, final_status
            assert final_status['intervals'] == FINAL_INTERVALS_AFTER_DRAIN, final_status
            assert final_status['active_views'] == 0, final_status
            timeline.mark('final_status', status=final_status)

            readback = control.request('begin', write=False)
            assert readback == {'ok': True, 'result': {'version': 45}}, readback
            assert ok(control, 'neighbors', node=DUP, direction='out') == []
            assert ok(control, 'neighbors', node=KEEP, direction='out', labels=['t']) == [[KEEP, 't', KEEP]]
            assert ok(control, 'neighbors', node=KEEP, direction='out', labels=['late']) == [[KEEP, 'late', 11000]]
            assert ok(control, 'neighbors', node=11001, direction='out') == [INDEPENDENT_EDGE]
            assert ok(control, 'commit') == {'version': 45, 'changed': False}
            record['drain'] = drain
            record['reclaimed'] = reclaimed
            record['final_status'] = final_status
            record['duration_ns'] = time.monotonic_ns() - timeline.started
            record['trace'] = timeline.trace()
            record['checks'].append('drill scenario complete')
            return record
        finally:
            close_state(state)
            record['service_rss_kib'] = state['service'].child.rss or 0
            record['service_exit_code'] = state['service'].child.proc.returncode


def _restart(root, transport, log):
    service = Service(root, transport=transport, log=log)
    service.__enter__()
    return service, service.client()


def _post_restart_checks(c2, expected_graph, expected_version, merged, timeline, label):
    began = c2.request('begin', write=False)
    assert began == {'ok': True, 'result': {'version': expected_version}}, (label, began)
    query_sweep(c2, expected_graph, NAMESPACE_NODES, timeline, label)
    if merged:
        assert ok(c2, 'neighbors', node=DUP, direction='out') == []
        assert ok(c2, 'neighbors', node=KEEP, direction='out', labels=['s']) == [[KEEP, 's', KEEP]]
        assert ok(c2, 'neighbors', node=KEEP, direction='out', labels=['t']) == [[KEEP, 't', KEEP]]
        assert ok(c2, 'neighbors', node=KEEP, direction='out', labels=['late']) == [[KEEP, 'late', 11000]]
        assert ok(c2, 'neighbors', node=11001, direction='out') == [INDEPENDENT_EDGE]
        assert_chain_new(c2)
    else:
        assert ok(c2, 'neighbors', node=DUP, direction='out', labels=['late']) == [[DUP, 'late', 11000]]
        assert ok(c2, 'neighbors', node=11001, direction='out') == [INDEPENDENT_EDGE]
        p9k = ok(c2, 'neighbors', node=DUP, direction='out', labels=['p'])
        assert len(p9k) == 65, p9k
        assert_chain_old(c2)
    assert ok(c2, 'commit') == {'version': expected_version, 'changed': False}


def run_crash_case(case, base_dir, plan, transport, log):
    """SIGKILL before merge durability ('plan') or after commit before reply ('commit')."""
    base = Path(base_dir) / f'crash-{case}'
    base.mkdir(parents=True, exist_ok=True)
    root = base / 'db'
    timeline = Timeline()
    summary = {'case': case, 'root': str(root), 'events': timeline.events}
    fifo_path = base / 'release.fifo'
    if case == 'plan':
        # Hold at merge_plan with the fixture's infinite pause, then kill.
        state = prepare_load(root, plan, transport, log, 'merge_plan', None, timeline)
        try:
            summary['pre_kill_version'] = 44
            close_state(state, kill_sig=signal.SIGKILL)
            summary['kill_code'] = state['killed_code']
            assert state['killed_code'] == -signal.SIGKILL
            merge_reply = state['merge_box'].get('reply')
            summary['merge_call_reply_after_kill'] = merge_reply
            assert merge_reply is not None and merge_reply['ok'] is False
        finally:
            pass
        svc2, c2 = _restart(root, transport, log)
        try:
            status = ok(c2, 'status')
            summary['restart_status_pre_merge'] = status
            assert status['version'] == 44, status
            _post_restart_checks(c2, state['graph'], 44, False, timeline, 'crash-plan-restart')
            # Re-request the merge: it must succeed now.
            mr = ok(c2, 'merge', remove=DUP, keep=KEEP)
            assert mr['version'] == 45 and mr['changed'] is True and mr['moved'] == MERGE_MOVED, mr
            gm = merge_transform(state['graph'], DUP, KEEP)
            _post_restart_checks(c2, gm, 45, True, timeline, 'crash-plan-remerged')
            drain, reclaimed = drain_collect(c2, timeline)
            assert [c['count'] for c in drain] == [128, 38, 0], drain
            assert reclaimed == TOTAL_DRAINED, reclaimed
            edit_version = batch_commit(c2, ('add', [AFTER_EDGE]))
            assert edit_version == 46, edit_version
            drain2, reclaimed2 = drain_collect(c2)
            assert reclaimed2 == 0
            summary['after_edit_version'] = edit_version
        finally:
            c2.close()
            svc2.__exit__(None, None, None)
        svc3, c3 = _restart(root, transport, log)
        try:
            status3 = ok(c3, 'status')
            assert status3['version'] == 46, status3
            began = c3.request('begin', write=False)
            assert began == {'ok': True, 'result': {'version': 46}}, began
            assert ok(c3, 'neighbors', node=12000, direction='out') == [AFTER_EDGE]
            assert ok(c3, 'neighbors', node=DUP, direction='out') == []
            assert ok(c3, 'neighbors', node=KEEP, direction='out', labels=['t']) == [[KEEP, 't', KEEP]]
            assert ok(c3, 'neighbors', node=KEEP, direction='out', labels=['late']) == [[KEEP, 'late', 11000]]
            assert_chain_new(c3)
            assert ok(c3, 'commit') == {'version': 46, 'changed': False}
            assert ok(c3, 'collect')['count'] == 0
            summary['final_readback'] = status3
        finally:
            c3.close()
            svc3.__exit__(None, None, None)
        summary['passed'] = True
        return summary
    if case == 'commit':
        with barrier_fifo(fifo_path):
            state = prepare_load(root, plan, transport, log,
                                 'merge_plan,merge_after_commit', fifo_path, timeline)
            try:
                release_barrier(fifo_path)  # release merge_plan; merge runs to commit barrier
                second = state['service'].child.read(timeout=30)
                assert second == {'barrier': 'merge_after_commit',
                                   'pid': state['service'].child.proc.pid}, second
                timeline.mark('barrier_merge_after_commit')
                close_state(state, kill_sig=signal.SIGKILL)
                summary['kill_code'] = state['killed_code']
                assert state['killed_code'] == -signal.SIGKILL
                merge_reply = state['merge_box'].get('reply')
                summary['merge_call_reply_after_kill'] = merge_reply
                assert merge_reply is not None and merge_reply['ok'] is False
            finally:
                pass
        svc2, c2 = _restart(root, transport, log)
        try:
            status = ok(c2, 'status')
            summary['restart_status_merged'] = status
            assert status['version'] == 45, status
            gm = merge_transform(state['graph'], DUP, KEEP)
            _post_restart_checks(c2, gm, 45, True, timeline, 'crash-commit-restart')
            drain, reclaimed = drain_collect(c2, timeline)
            assert [c['count'] for c in drain] == [128, 38, 0], drain
            assert reclaimed == TOTAL_DRAINED, reclaimed
            edit_version = batch_commit(c2, ('add', [AFTER_EDGE]))
            assert edit_version == 46, edit_version
            drain2, reclaimed2 = drain_collect(c2)
            assert reclaimed2 == 0
            summary['after_edit_version'] = edit_version
        finally:
            c2.close()
            svc2.__exit__(None, None, None)
        svc3, c3 = _restart(root, transport, log)
        try:
            status3 = ok(c3, 'status')
            assert status3['version'] == 46, status3
            began = c3.request('begin', write=False)
            assert began == {'ok': True, 'result': {'version': 46}}, began
            assert ok(c3, 'neighbors', node=12000, direction='out') == [AFTER_EDGE]
            assert ok(c3, 'neighbors', node=DUP, direction='out') == []
            assert ok(c3, 'neighbors', node=KEEP, direction='out', labels=['t']) == [[KEEP, 't', KEEP]]
            assert ok(c3, 'neighbors', node=KEEP, direction='out', labels=['late']) == [[KEEP, 'late', 11000]]
            assert_chain_new(c3)
            assert ok(c3, 'commit') == {'version': 46, 'changed': False}
            assert ok(c3, 'collect')['count'] == 0
            summary['final_readback'] = status3
        finally:
            c3.close()
            svc3.__exit__(None, None, None)
        summary['passed'] = True
        return summary
    raise ValueError(case)


def run_capacity_checks(base_dir, transport, log):
    """Whole-batch merge rejection at the 8192 identity and 32768 interval caps."""
    base = Path(base_dir)
    report = {}

    # --- Identity cap: exactly 8192 heads, one of them a 9000 edge whose
    #     migrated target would be a brand-new identity (-> 8193). ----------
    root = base / 'cap-identities' / 'db'
    svc = Service(root, transport=transport, log=log)
    svc.__enter__()
    c = svc.client()
    try:
        version = 0
        for batch_index in range(128):
            edges = []
            for j in range(64):
                k = batch_index * 64 + j
                if k == 8191:
                    edges.append([DUP, 'cap', 7777])
                else:
                    edges.append([0, 'g', k])
            version += 1
            assert batch_commit(c, ('add', edges)) == version
        status = ok(c, 'status')
        assert (status['version'], status['identities'], status['intervals']) == (128, 8192, 8192), status
        rejected = c.request('merge', remove=DUP, keep=KEEP)
        assert rejected['ok'] is False and rejected['error']['code'] == 'LIMIT', rejected
        after = ok(c, 'status')
        assert (after['version'], after['identities'], after['intervals']) == (128, 8192, 8192), after
        assert c.request('begin', write=False)['result']['version'] == 128
        assert ok(c, 'neighbors', node=DUP, direction='out', labels=['cap']) == [[DUP, 'cap', 7777]]
        assert ok(c, 'neighbors', node=KEEP, direction='out', labels=['cap']) == []
        assert ok(c, 'commit') == {'version': 128, 'changed': False}
        # The service is still writable; a removal needs no new identity.
        assert batch_commit(c, ('remove', [[0, 'g', 0]])) == 129
        assert ok(c, 'status')['version'] == 129
        report['identity_cap'] = dict(passed=True, rejected=rejected['error'], status=after)
    finally:
        c.close()
        svc.__exit__(None, None, None)

    # --- Interval cap: 64 cycled identities (one touching 9000) reach exactly
    #     32768 intervals; merging would add one more logical interval. ------
    root = base / 'cap-intervals' / 'db'
    svc = Service(root, transport=transport, log=log)
    svc.__enter__()
    c = svc.client()
    try:
        age_edges = [[0, 'age', n] for n in range(1, 64)] + [[DUP, 'age', 1]]
        assert len(age_edges) == 64
        assert batch_commit(c, ('add', age_edges)) == 1
        version = 1
        for _ in range(511):
            version += 1
            assert batch_commit(c, ('remove', age_edges)) == version
            version += 1
            assert batch_commit(c, ('add', age_edges)) == version
        status = ok(c, 'status')
        assert (status['identities'], status['intervals']) == (64, 32768), status
        assert status['version'] == version == 1023, status
        rejected = c.request('merge', remove=DUP, keep=KEEP)
        assert rejected['ok'] is False and rejected['error']['code'] == 'LIMIT', rejected
        after = ok(c, 'status')
        assert (after['version'], after['identities'], after['intervals']) == (1023, 64, 32768), after
        assert c.request('begin', write=False)['result']['version'] == 1023
        assert ok(c, 'neighbors', node=DUP, direction='out', labels=['age']) == [[DUP, 'age', 1]]
        assert ok(c, 'neighbors', node=KEEP, direction='out', labels=['age']) == []
        assert ok(c, 'commit') == {'version': 1023, 'changed': False}
        assert batch_commit(c, ('remove', [[DUP, 'age', 1]])) == 1024
        report['interval_cap'] = dict(passed=True, rejected=rejected['error'], status=after)
    finally:
        c.close()
        svc.__exit__(None, None, None)
    return report
