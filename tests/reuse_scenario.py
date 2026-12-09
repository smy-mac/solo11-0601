"""Deterministic offline regression for explicit slot-reuse commits.

The choreography in this module has no random input: it replays the exact
five-connection ordering from the task specification and is shared by the
unittest module (``tests.test_reuse``) and the standalone verifier
(``tools/verify_reuse.py``).

Connections (all real TCP clients to the production service entry):

* ``cR``  : read view pinned at version 128 for the whole scenario.
* ``cT1`` : write transaction based at 128 staging removal of (8000,p,8001).
* ``cT2`` : write transaction based at 128 staging four removals, one of
            which is the independent (7999,p,8000) delete.
* ``cT3`` : write transaction based at 128 that stays idle until version 131.
* ``cC5`` : the fifth connection: freezes the 128-version baseline, commits
            the v129 low-edge deletion and the v130 reuse batch, then hosts
            the version-130/131 read views and reclamation.
"""
import json
import signal
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from tests.processes import Service, ok
from tests.workload import expected

PAGE_BUDGETS = {
    'graph.sqlite3': 33_554_432,       # 8192 * 4096
    'graph.sqlite3-wal': 33_816_992,   # task WAL high-water budget
    'graph.sqlite3-shm': 98_304,       # 3 * 32768
}
FILE_NAMES = tuple(PAGE_BUDGETS)

# Fixed, random-free input.
CHAIN = [(i, 'p', i + 1) for i in range(8192)]
LOW3 = [(0, 'p', 1), (1, 'p', 2), (2, 'p', 3)]
T2_EDGES = LOW3 + [(7999, 'p', 8000)]
T1_EDGE = (8000, 'p', 8001)
REUSE_130 = [(9000, 'p', 9001), (9001, 'p', 9002)]
T3_EDGE = (9010, 'p', 9011)
CRASH_EXTRA = (9040, 'p', 9041)

GRAPH_128 = set(CHAIN)
GRAPH_130 = set(CHAIN) - set(LOW3) | set(REUSE_130)
GRAPH_131 = GRAPH_130 - {T1_EDGE}
GRAPH_132 = GRAPH_131 | {T3_EDGE}


def lists(edges):
    return [list(edge) for edge in edges]


def canonical_input():
    """Stable SHA-able description of the fixed scenario input."""
    return json.dumps(
        {'chain': CHAIN, 'low3': LOW3, 't2': T2_EDGES, 't1': T1_EDGE,
         'reuse_130': REUSE_130, 't3': T3_EDGE, 'crash_extra': CRASH_EXTRA,
         'batches': 64, 'identity_cap': 8192, 'interval_cap': 32768},
        sort_keys=True, separators=(',', ':')).encode('ascii')


class FileMeter:
    """Samples the three SQLite files and records boundary lengths/HWM."""

    def __init__(self, root, sample_seconds=0.01):
        self.root = Path(root)
        self.sample_seconds = sample_seconds
        self.hwm = {name: 0 for name in FILE_NAMES}
        self.boundaries = []
        self._stop = threading.Event()
        self._thread = None
        self.started_ns = time.monotonic_ns()

    def sizes(self):
        result = {}
        for name in FILE_NAMES:
            try:
                result[name] = (self.root / name).stat().st_size
            except FileNotFoundError:
                result[name] = 0
        return result

    def _loop(self):
        while not self._stop.is_set():
            for name, size in self.sizes().items():
                if size > self.hwm[name]:
                    self.hwm[name] = size
            self._stop.wait(self.sample_seconds)

    def start(self):
        self.root.mkdir(parents=True, exist_ok=True)
        self._thread = threading.Thread(target=self._loop, name='file-meter', daemon=True)
        self._thread.start()
        return self

    def boundary(self, label):
        sizes = self.sizes()
        for name, size in sizes.items():
            self.hwm[name] = max(self.hwm[name], size)
        record = {'label': label, 'elapsed_ns': time.monotonic_ns() - self.started_ns,
                  'sizes': sizes}
        self.boundaries.append(record)
        return record

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self.boundary('meter_stop')
        return self.report()

    def report(self):
        return {'hwm': dict(self.hwm), 'budgets': dict(PAGE_BUDGETS),
                'within_budget': all(self.hwm[name] <= PAGE_BUDGETS[name] for name in FILE_NAMES),
                'boundaries': self.boundaries}


def preload_frozen(client, meter=None):
    """Write (i,p,i+1), i=0..8191, in increasing i, 64 per batch -> v128."""
    for batch_index, base in enumerate(range(0, len(CHAIN), 64)):
        chunk = CHAIN[base:base + 64]
        assert ok(client, 'begin', write=True) == {'version': batch_index}
        assert ok(client, 'add', edges=lists(chunk)) == {'staged': 64}
        assert ok(client, 'commit') == {'version': batch_index + 1, 'changed': True}
    if meter is not None:
        meter.boundary('preload_v128')
    status = ok(client, 'status')
    assert status['version'] == 128 and status['identities'] == 8192, status
    assert status['intervals'] == 8192 and status['retired'] == 0, status
    return status


def assert_oracle(client, graph, op, **query):
    reply = ok(client, op, **query)
    wanted = expected(graph, op, **query)
    assert reply == wanted, (op, query, wanted, reply)
    return reply


def check_reader_at_128(c_r):
    """The original pinned view keeps the full chain, including reverse paths."""
    for node in (0, 1, 2, 3, 7999, 8000, 8191, 9000, 9002):
        assert_oracle(c_r, GRAPH_128, 'neighbors', node=node, direction='out')
        assert_oracle(c_r, GRAPH_128, 'neighbors', node=node, direction='in')
    out0 = ok(c_r, 'neighbors', node=0, direction='out')
    assert out0 == [[0, 'p', 1]], out0
    paths0 = ok(c_r, 'paths', node=0, direction='out', max_hops=3)
    assert paths0[-1] == {
        'nodes': [0, 1, 2, 3],
        'edges': [[0, 'p', 1], [1, 'p', 2], [2, 'p', 3]]}, paths0
    paths3in = ok(c_r, 'paths', node=3, direction='in', max_hops=3)
    assert paths3in[-1] == {
        'nodes': [3, 2, 1, 0],
        'edges': [[2, 'p', 3], [1, 'p', 2], [0, 'p', 1]]}, paths3in
    # New reuse edges are beyond this frozen snapshot in every direction.
    assert ok(c_r, 'neighbors', node=9000, direction='out') == []
    assert ok(c_r, 'neighbors', node=9002, direction='in') == []
    assert_oracle(c_r, GRAPH_128, 'paths', node=0, direction='out', max_hops=6)


def check_view_at_130(c):
    """Fresh v130 view: reuse chain visible both ways with two-hop paths."""
    for node in (0, 1, 2, 3, 7999, 8000, 9000, 9001, 9002):
        assert_oracle(c, GRAPH_130, 'neighbors', node=node, direction='out')
        assert_oracle(c, GRAPH_130, 'neighbors', node=node, direction='in')
    assert ok(c, 'neighbors', node=9000, direction='out') == [[9000, 'p', 9001]]
    assert ok(c, 'neighbors', node=9001, direction='out') == [[9001, 'p', 9002]]
    assert ok(c, 'neighbors', node=9001, direction='in') == [[9000, 'p', 9001]]
    assert ok(c, 'neighbors', node=9002, direction='in') == [[9001, 'p', 9002]]
    p2 = ok(c, 'paths', node=9000, direction='out', max_hops=2)
    assert {'nodes': [9000, 9001, 9002],
            'edges': [[9000, 'p', 9001], [9001, 'p', 9002]]} in p2, p2
    rp2 = ok(c, 'paths', node=9002, direction='in', max_hops=2)
    assert {'nodes': [9002, 9001, 9000],
            'edges': [[9001, 'p', 9002], [9000, 'p', 9001]]} in rp2, rp2
    # The three committed deletions are invisible from the new view.
    assert ok(c, 'neighbors', node=0, direction='out') == []
    assert ok(c, 'neighbors', node=1, direction='in') == []
    assert ok(c, 'neighbors', node=2, direction='in') == []
    assert ok(c, 'neighbors', node=3, direction='in') == []
    assert_oracle(c, GRAPH_130, 'paths', node=9000, direction='out', max_hops=2)
    assert_oracle(c, GRAPH_130, 'paths', node=9002, direction='in', max_hops=2)


def direct_sql(root):
    return sqlite3.connect(str(Path(root) / 'graph.sqlite3'), timeout=10)


def edge_interval_rows(db, table, edge):
    src, label, dst = edge
    return db.execute(
        f'SELECT born,end FROM {table} WHERE src=? AND label=? AND dst=? ORDER BY born',
        (src, label, dst)).fetchall()


def verify_disk_final(root, *, version=132, identities=8192, intervals=8191,
                       retired_set=set(LOW3), gone=LOW3 + [T1_EDGE],
                       live=REUSE_130 + [T3_EDGE] + [(7999, 'p', 8000)]):
    """Post-shutdown physical checks: counts, lineage and real deletion."""
    db = direct_sql(root)
    try:
        assert db.execute('PRAGMA integrity_check').fetchone()[0] == 'ok'
        assert db.execute('PRAGMA user_version').fetchone()[0] == 2
        state = db.execute('SELECT version,identities,intervals FROM state WHERE id=1').fetchone()
        assert state == (version, identities, intervals), state
        assert db.execute('SELECT count(*) FROM heads').fetchone()[0] == identities
        retired = {tuple(row) for row in db.execute(
            'SELECT src,label,dst FROM retired ORDER BY src,label,dst')}
        assert retired == set(retired_set), retired
        for edge in gone:
            for table in ('forward', 'reverse'):
                rows = edge_interval_rows(db, table, edge)
                assert rows == [], (table, edge, rows)
        for edge in live:
            for table in ('forward', 'reverse'):
                rows = edge_interval_rows(db, table, edge)
                assert len(rows) == 1 and rows[0][1] is None, (table, edge, rows)
        # Every forward interval still has its reverse mirror.
        mismatch = db.execute('''SELECT 1 FROM forward f WHERE NOT EXISTS (
            SELECT 1 FROM reverse r WHERE r.src=f.src AND r.dst=f.dst AND r.label=f.label
            AND r.born=f.born AND r.end IS f.end) LIMIT 1''').fetchone()
        assert mismatch is None
        return {'state': state, 'retired': sorted(retired)}
    finally:
        db.close()


def run_five_connection_scenario(root, *, meter=None, transport=None, log=None):
    """The mandated five-connection ordering. Raises AssertionError on any miss."""
    root = Path(root)
    steps = []
    started = time.monotonic_ns()

    def step(label, **info):
        record = {'step': label, **info}
        steps.append(record)
        if meter is not None:
            meter.boundary(label)
        return record

    with Service(root, transport=transport, log=log) as service:
        c_r = service.client()
        c_t1 = service.client()
        c_t2 = service.client()
        c_t3 = service.client()
        c5 = service.client()
        clients = [c_r, c_t1, c_t2, c_t3, c5]
        service_pid = service.child.proc.pid
        try:
            step('service_ready', pid=service_pid, transport=service.transport)
            # Connection 5 freezes the baseline: 128 batches -> version 128.
            preload_frozen(c5, meter)
            step('baseline_v128')

            # One pinned read view and three old write transactions, all at 128.
            assert ok(c_r, 'begin', write=False) == {'version': 128}
            assert ok(c_t1, 'begin', write=True) == {'version': 128}
            assert ok(c_t2, 'begin', write=True) == {'version': 128}
            assert ok(c_t3, 'begin', write=True) == {'version': 128}
            assert ok(c_t1, 'remove', edges=lists([T1_EDGE])) == {'staged': 1}
            assert ok(c_t2, 'remove', edges=lists(T2_EDGES)) == {'staged': 4}
            step('four_old_transactions_pinned')

            # Connection 5 commits the first three low-edge deletions -> v129.
            assert ok(c5, 'begin', write=True) == {'version': 128}
            assert ok(c5, 'remove', edges=lists(LOW3)) == {'staged': 3}
            assert ok(c5, 'commit') == {'version': 129, 'changed': True}
            step('v129_low3_deleted')

            # Explicit reuse submission of two never-registered identities.
            assert ok(c5, 'begin', write=True) == {'version': 129}
            assert ok(c5, 'add', edges=lists(REUSE_130)) == {'staged': 2}
            reply = c5.request('commit', reuse=True)
            assert reply == {'ok': True, 'result': {'version': 130, 'changed': True}}, reply
            step('v130_reuse_committed')

            # A fresh view at 130 sees the reuse chain both ways and two hops.
            assert ok(c5, 'begin', write=False) == {'version': 130}
            check_view_at_130(c5)
            step('new_view_v130_checked')

            # The original 128 reader is unchanged, including reverse 3-hop.
            check_reader_at_128(c_r)
            step('old_reader_v128_checked')

            # Reclamation while every old view/transaction is still pinned:
            # floor is 128, so nothing eligible yet and results stay identical.
            collect_reply = ok(c5, 'collect')
            assert collect_reply == {'count': 0, 'forward': 0, 'reverse': 0, 'floor': 128}, collect_reply
            step('collect_under_pins', collect=collect_reply)
            check_view_at_130(c5)
            check_reader_at_128(c_r)
            step('queries_unchanged_after_collect')

            # T1's independent deletion commits -> version 131.
            assert ok(c_t1, 'commit') == {'version': 131, 'changed': True}
            step('v131_t1_committed')

            # Refresh connection 5's read view to 131 and inspect T1/T2 edges.
            assert ok(c5, 'abort') == {}
            assert ok(c5, 'begin', write=False) == {'version': 131}
            assert_oracle(c5, GRAPH_131, 'neighbors', node=8000, direction='out')
            assert ok(c5, 'neighbors', node=8000, direction='out') == []
            assert ok(c5, 'neighbors', node=8000, direction='in') == [[7999, 'p', 8000]]
            assert ok(c5, 'neighbors', node=7999, direction='out') == [[7999, 'p', 8000]]
            assert ok(c5, 'neighbors', node=0, direction='out') == []
            assert ok(c5, 'neighbors', node=3, direction='in') == []
            step('view_v131_checked')

            # T2 fails as a whole; its independent (7999) delete must not land.
            conflict = c_t2.request('commit')
            assert conflict['ok'] is False, conflict
            assert conflict['error']['code'] == 'WRITE_CONFLICT', conflict
            step('t2_write_conflict', error=conflict['error'])
            assert ok(c5, 'neighbors', node=8000, direction='in') == [[7999, 'p', 8000]]
            assert ok(c5, 'neighbors', node=7999, direction='out') == [[7999, 'p', 8000]]
            assert ok(c5, 'neighbors', node=0, direction='out') == []
            step('t2_independent_delete_not_applied')

            # T3 stages its first-ever edit on the 128 base and reuses a slot.
            assert ok(c_t3, 'add', edges=lists([T3_EDGE])) == {'staged': 1}
            t3_reply = c_t3.request('commit', reuse=True)
            if t3_reply.get('ok'):
                assert t3_reply['result'] == {'version': 132, 'changed': True}, t3_reply
                t3_outcome = 'v132_confirmed'
            else:
                # The specification permits an explicit reopen demand when the
                # service cannot confirm the edit is conflict-free.
                assert t3_reply['error']['code'] in ('TX_REOPEN', 'REOPEN_REQUIRED'), t3_reply
                status = ok(c5, 'status')
                assert status['version'] == 131, status
                t3_outcome = 'reopen_required'
                assert ok(c_t3, 'begin', write=True) == {'version': 131}
                assert ok(c_t3, 'add', edges=lists([T3_EDGE])) == {'staged': 1}
                assert ok(c_t3, 'commit', reuse=True) == {'version': 132, 'changed': True}
            step('t3_reuse_commit', outcome=t3_outcome)

            # Release the old reader and the v131 read view, then reclaim.
            assert ok(c_r, 'abort') == {}
            assert ok(c5, 'abort') == {}
            collections = []
            for _ in range(8):
                result = ok(c5, 'collect')
                collections.append(result)
                if result['count'] == 0:
                    break
            assert collections[0] == {'count': 4, 'forward': 4, 'reverse': 4, 'floor': 132}, collections
            assert collections[-1]['count'] == 0, collections
            step('final_reclamation', collections=collections)

            # A final current view at 132 sees T3's edge; status is coherent.
            assert ok(c5, 'begin', write=False) == {'version': 132}
            assert ok(c5, 'neighbors', node=9010, direction='out') == [[9010, 'p', 9011]]
            assert ok(c5, 'neighbors', node=9011, direction='in') == [[9010, 'p', 9011]]
            assert_oracle(c5, GRAPH_132, 'neighbors', node=9010, direction='out')
            final_status = ok(c5, 'status')
            assert final_status['version'] == 132
            assert (final_status['identities'], final_status['intervals'], final_status['retired']) == (
                8192, 8191, 3), final_status
            assert ok(c5, 'abort') == {}
            step('final_status', status=final_status)
        finally:
            for client in clients:
                client.close()
        elapsed_ns = time.monotonic_ns() - started
    disk = verify_disk_final(root)
    if meter is not None:
        meter.boundary('service_stopped_disk_verified')
    return {'steps': steps, 't3_outcome': t3_outcome, 'collections': collections,
            'final_status': final_status, 'disk': disk, 'service_pid': service_pid,
            'elapsed_ns': elapsed_ns}


def run_capacity_rejection(root, *, meter=None, transport=None, log=None):
    """Full live registry + insufficient reusable slots => whole batch rejected."""
    root = Path(root)
    with Service(root, transport=transport, log=log) as service, service.client() as c:
        preload_frozen(c, meter)
        step = lambda label: meter.boundary(label) if meter is not None else None

        # All 8192 identities are live: reuse has no deleted slot to take.
        assert ok(c, 'begin', write=True) == {'version': 128}
        assert ok(c, 'add', edges=lists(REUSE_130)) == {'staged': 2}
        reply = c.request('commit', reuse=True)
        assert reply['ok'] is False and reply['error']['code'] == 'LIMIT', reply
        step('reuse_all_live_rejected')
        status = ok(c, 'status')
        assert status['version'] == 128 and status['identities'] == 8192
        assert status['intervals'] == 8192 and status['retired'] == 0, status

        # One committed deletion opens exactly one reusable slot; a batch of
        # three new identities must fail as a whole and transfer nothing.
        assert ok(c, 'begin', write=True) == {'version': 128}
        assert ok(c, 'remove', edges=lists([T1_EDGE]))
        assert ok(c, 'commit') == {'version': 129, 'changed': True}
        assert ok(c, 'begin', write=True) == {'version': 129}
        assert ok(c, 'add', edges=lists([(9100, 'p', 9101), (9101, 'p', 9102), (9102, 'p', 9103)]))
        reply = c.request('commit', reuse=True)
        assert reply['ok'] is False and reply['error']['code'] == 'LIMIT', reply
        step('reuse_batch_exceeds_slots_rejected')
        status = ok(c, 'status')
        assert status['version'] == 129 and status['identities'] == 8192
        assert status['intervals'] == 8192 and status['retired'] == 0, status

        # Ordinary (non-reuse) submission at the full permanent cap still fails.
        assert ok(c, 'begin', write=True) == {'version': 129}
        assert ok(c, 'add', edges=lists([(9200, 'p', 9201)]))
        reply = c.request('commit')
        assert reply['ok'] is False and reply['error']['code'] == 'LIMIT', reply
        step('normal_commit_full_rejected')
        assert ok(c, 'status')['version'] == 129
    db = direct_sql(root)
    try:
        assert db.execute('SELECT count(*) FROM heads').fetchone()[0] == 8192
        assert db.execute('SELECT count(*) FROM retired').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM heads WHERE live=0').fetchone()[0] == 1
        assert db.execute('SELECT last,live FROM heads WHERE src=8000').fetchone() == (129, 0)
        for edge in REUSE_130 + [(9100, 'p', 9101), (9101, 'p', 9102), (9102, 'p', 9103),
                                  (9200, 'p', 9201)]:
            assert edge_interval_rows(db, 'forward', edge) == [], edge
            assert edge_interval_rows(db, 'reverse', edge) == [], edge
    finally:
        db.close()
    if meter is not None:
        meter.boundary('capacity_check_done')
    return {'root': str(root)}


def _check_recovered_130(c):
    assert ok(c, 'neighbors', node=9000, direction='out') == [[9000, 'p', 9001]]
    assert ok(c, 'neighbors', node=9001, direction='out') == [[9001, 'p', 9002]]
    assert ok(c, 'neighbors', node=9002, direction='in') == [[9001, 'p', 9002]]
    p2 = ok(c, 'paths', node=9000, direction='out', max_hops=2)
    assert {'nodes': [9000, 9001, 9002],
            'edges': [[9000, 'p', 9001], [9001, 'p', 9002]]} in p2
    assert ok(c, 'neighbors', node=0, direction='out') == []
    assert ok(c, 'neighbors', node=3, direction='in') == []


def run_crash_replay(root, phase, *, meter=None, transport=None, log=None):
    """Replay the v130 reuse commit with SIGKILL at a durability boundary.

    phase='commit_forward' kills before the commit boundary (rollback to v129);
    phase='after_commit' kills after the durable commit but before the reply.
    """
    assert phase in ('commit_forward', 'after_commit')
    root = Path(root)
    report = {'phase': phase, 'steps': []}

    def step(label, **info):
        record = {'step': label, **info}
        report['steps'].append(record)
        if meter is not None:
            meter.boundary(label)

    # 1) Build the v129 prefix with a normal production service.
    with Service(root, transport=transport, log=log) as service, service.client() as c:
        preload_frozen(c, meter)
        assert ok(c, 'begin', write=True) == {'version': 128}
        assert ok(c, 'remove', edges=lists(LOW3))
        assert ok(c, 'commit') == {'version': 129, 'changed': True}
    step('prefix_v129_shutdown')

    # 2) Barrier service: drive the v130 reuse commit and kill at the boundary.
    barrier_service = Service(root, transport=transport, phase=phase, log=log)
    try:
        barrier_service.__enter__()
        c = barrier_service.client()
        assert ok(c, 'begin', write=True) == {'version': 129}
        assert ok(c, 'add', edges=lists(REUSE_130)) == {'staged': 2}
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(c.request, 'commit', reuse=True)
            barrier = barrier_service.child.read(timeout=30)
            assert barrier == {'barrier': phase.split(':')[0],
                               'pid': barrier_service.child.proc.pid}, barrier
            step('barrier_reached', barrier=barrier)
            exit_code = barrier_service.child.exit(signal.SIGKILL, timeout=15)
            assert exit_code == -signal.SIGKILL, exit_code
            reply = future.result(timeout=15)
        assert reply['ok'] is False and reply['error']['code'] in ('COMMIT_UNKNOWN', 'CONNECTION'), reply
        c.close()
        step('service_killed', exit_code=exit_code, client_reply=reply['error']['code'])
    finally:
        barrier_service.__exit__(None, None, None)
    if meter is not None:
        meter.boundary('after_kill')

    # 3) Normal restart from the SAME directory.
    with Service(root, transport=transport, log=log) as service, service.client() as c:
        status = ok(c, 'status')
        report['recovered_status'] = status
        if phase == 'commit_forward':
            assert status['version'] == 129, status
            assert (status['identities'], status['intervals'], status['retired']) == (8192, 8192, 0), status
            db = direct_sql(root)
            try:
                assert db.execute('SELECT count(*) FROM heads').fetchone()[0] == 8192
                assert db.execute('SELECT count(*) FROM retired').fetchone()[0] == 0
                live0 = {tuple(r) for r in db.execute(
                    'SELECT src,label,dst FROM heads WHERE live=0 ORDER BY src,label,dst')}
                assert live0 == set(LOW3), live0
                assert db.execute('SELECT count(*) FROM forward').fetchone()[0] == 8192
            finally:
                db.close()
            assert ok(c, 'begin', write=False) == {'version': 129}
            assert ok(c, 'neighbors', node=9000, direction='out') == []
            assert ok(c, 'neighbors', node=0, direction='out') == []
            assert ok(c, 'neighbors', node=3, direction='in') == []
            ok(c, 'abort')
            # Re-issuing the identical batch must now publish version 130.
            assert ok(c, 'begin', write=True) == {'version': 129}
            assert ok(c, 'add', edges=lists(REUSE_130))
            assert ok(c, 'commit', reuse=True) == {'version': 130, 'changed': True}
            recovered_version = 130
            step('recovered_v129_reissued_v130')
        else:
            assert status['version'] == 130, status
            assert (status['identities'], status['intervals'], status['retired']) == (8192, 8194, 2), status
            assert ok(c, 'begin', write=False) == {'version': 130}
            _check_recovered_130(c)
            ok(c, 'abort')
            step('recovered_v130_complete')
            recovered_version = 130

        # 4) One independent edit via reuse -> version 131, then reclaim.
        assert ok(c, 'begin', write=True) == {'version': recovered_version}
        assert ok(c, 'add', edges=lists([CRASH_EXTRA]))
        assert ok(c, 'commit', reuse=True) == {'version': 131, 'changed': True}
        collections = []
        for _ in range(8):
            result = ok(c, 'collect')
            collections.append(result)
            if result['count'] == 0:
                break
        assert collections[0] == {'count': 3, 'forward': 3, 'reverse': 3, 'floor': 131}, collections
        assert collections[-1]['count'] == 0
        report['collections'] = collections
        assert ok(c, 'status')['version'] == 131
        step('extra_edit_and_collect', collections=collections)

    # 5) Another restart: version continuity and bidirectional results.
    with Service(root, transport=transport, log=log) as service, service.client() as c:
        status = ok(c, 'status')
        assert status['version'] == 131, status
        assert (status['identities'], status['intervals'], status['retired']) == (8192, 8192, 3), status
        assert ok(c, 'begin', write=False) == {'version': 131}
        _check_recovered_130(c)
        assert ok(c, 'neighbors', node=9040, direction='out') == [[9040, 'p', 9041]]
        assert ok(c, 'neighbors', node=9041, direction='in') == [[9040, 'p', 9041]]
        assert ok(c, 'neighbors', node=0, direction='out') == []
        assert ok(c, 'neighbors', node=3, direction='in') == []
        paths_extra = ok(c, 'paths', node=9000, direction='out', max_hops=3)
        assert any(p['nodes'] == [9000, 9001, 9002] for p in paths_extra), paths_extra
        ok(c, 'abort')
        step('final_restart_verified', status=status)
    disk = verify_disk_final(
        root, version=131, identities=8192, intervals=8192,
        retired_set=set(LOW3), gone=LOW3,
        live=REUSE_130 + [CRASH_EXTRA])
    report['disk'] = disk
    if meter is not None:
        meter.boundary('crash_replay_done')
    return report
