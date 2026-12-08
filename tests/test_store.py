import concurrent.futures
import hashlib
from pathlib import Path
import signal
import sqlite3
import tempfile
import time
import unittest

from snapshot_adjacency_store.protocol import FRAME
from snapshot_adjacency_store.store import MAIN_BYTES, SHM_BYTES, WAL_BYTES
from tests.processes import Service, await_value, choose_transport, ok
from tests.workload import batch, expected, make_plan, run_round


class Integration(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory(prefix='graph-'))
        self.root = Path(self.directory) / 'db'

    def error(self, client, code, op, **request):
        actual = client.request(op, **request)
        self.assertFalse(actual['ok'], actual)
        self.assertEqual(actual['error']['code'], code, actual)

    def assert_graph(self, client, version, graph, *, write=False):
        self.assertEqual(ok(client, 'begin', write=write)['version'], version)
        self.check_queries(client, graph)
        self.assertEqual(ok(client, 'commit'), {'version': version, 'changed': False})

    def check_queries(self, client, graph):
        for direction in ('out', 'in'):
            for start in (0, 1, 2, 3, 4, 99):
                for filter_tags in (None, [], ['b', 'M']):
                    fields = dict(node=start, direction=direction)
                    if filter_tags is not None:
                        fields['labels'] = filter_tags
                    self.assertEqual(ok(client, 'neighbors', **fields), expected(graph, 'neighbors', **fields))
                    for target in (None, 3):
                        query = dict(fields, max_hops=6)
                        if target is not None:
                            query['target'] = target
                        self.assertEqual(ok(client, 'paths', **query), expected(graph, 'paths', **query))

    def test_normal_and_illegal(self):
        graph = {(0, 'b', 1), (0, 'A', 1), (0, 'b', 2), (1, 'M', 3),
                 (2, 'M', 3), (3, 'b', 0), (3, 'b', 3), (3, 'b', 4)}
        with Service(self.root) as service, service.client() as client, service.client() as old:
            self.error(client, 'TX_STATE', 'neighbors', node=0, direction='out')
            self.assertEqual(batch(client, ('add', sorted(graph))), 1)
            ok(old, 'begin', write=False)
            self.error(old, 'TX_STATE', 'remove', edges=[[0, 'b', 1]])
            ok(client, 'begin', write=True)
            replacement = (1, 'b', 4)
            ok(client, 'add', edges=[replacement])
            ok(client, 'remove', edges=[(1, 'M', 3)])
            self.error(client, 'BAD_INPUT', 'add', edges=[[0, 'badprefix', 4], [True, 'b', 1]])
            self.error(client, 'BAD_INPUT', 'paths', node=0, direction='out', max_hops=7)
            self.error(client, 'BAD_INPUT', 'neighbors', node=0, direction='out', labels=['é'])
            self.assertEqual(client.exchange(b'{"op":"status","op":"abort"}\n')['error']['code'], 'BAD_INPUT')
            edited = graph - {(1, 'M', 3)} | {replacement}
            self.check_queries(client, edited)
            self.assertEqual(ok(client, 'commit')['version'], 2)
            self.check_queries(old, graph)
            self.assertEqual(ok(client, 'collect')['count'], 0)
            self.assertEqual(batch(client, ('add', [(1, 'M', 3)])), 3)
            self.assert_graph(client, 3, graph | {replacement})
            self.check_queries(old, graph)
            ok(old, 'abort')
            self.assertEqual(ok(client, 'collect'), dict(floor=3, count=1, forward=1, reverse=1))
            self.assertEqual(ok(client, 'status')['intervals'], 9)

    def test_intents_and_independent_writers(self):
        with Service(self.root) as service, service.client() as first, service.client() as other:
            for conn in (first, other):
                ok(conn, 'begin', write=True)
                ok(conn, 'remove', edges=[[0, 'missing', 1]])
            self.assertEqual(ok(first, 'commit')['version'], 1)
            self.error(other, 'WRITE_CONFLICT', 'commit')
            self.error(other, 'TX_STATE', 'commit')
            self.assertEqual(ok(first, 'status')['identities'], 1)
            for conn, edge in ((first, [0, 'a', 1]), (other, [1, 'a', 2])):
                ok(conn, 'begin', write=True)
                ok(conn, 'add', edges=[edge])
            self.assertEqual(ok(first, 'commit')['version'], 2)
            self.assertEqual(ok(other, 'commit')['version'], 3)
            self.assert_graph(other, 3, {(0, 'a', 1), (1, 'a', 2)})

    def test_capacity_and_query_budgets(self):
        with Service(self.root) as service, service.client() as client:
            for base in range(0, 8192, 64):
                edges = [[0 if dst < 257 else dst, 'a', dst + 1] for dst in range(base, base + 64)]
                self.assertEqual(batch(client, ('add', edges)), base // 64 + 1)
            state = ok(client, 'status')
            self.assertEqual((state['identities'], state['intervals']), (8192, 8192))
            self.assertLessEqual(state['database_bytes'], MAIN_BYTES)
            self.assertLessEqual(state['wal_bytes'], WAL_BYTES)
            self.assertLessEqual(state['shm_bytes'], SHM_BYTES)
            ok(client, 'begin', write=True)
            self.error(client, 'LIMIT', 'neighbors', node=0, direction='out')
            self.error(client, 'LIMIT', 'paths', node=0, direction='out', max_hops=1)
            self.assertEqual(ok(client, 'neighbors', node=0, direction='out', labels=[]), [])
            ok(client, 'remove', edges=[[0, 'a', 1], [0, 'new', 1]])
            self.error(client, 'LIMIT', 'commit')
            self.assertEqual(ok(client, 'status')['version'], 128)
            ok(client, 'begin', write=False)
            self.assertEqual(ok(client, 'neighbors', node=1, direction='in'), [[0, 'a', 1]])
            ok(client, 'abort')
            self.assertEqual(batch(client, ('remove', [[0, 'a', 1]])), 129)
            self.assertEqual(ok(client, 'collect')['count'], 1)
            self.assertEqual(ok(client, 'status')['identities'], 8192)

    def test_history_capacity_candidate_budget_and_batched_gc(self):
        edges = [[0, 'age', node] for node in range(1, 65)]
        with Service(self.root) as service, service.client() as client, service.client() as pin:
            self.assertEqual(batch(client, ('add', edges)), 1)
            ok(pin, 'begin', write=False)
            for _ in range(511):
                batch(client, ('remove', edges))
                batch(client, ('add', edges))
            self.assertEqual(batch(client, ('remove', edges)), 1024)
            self.assertEqual(ok(client, 'status')['intervals'], 32768)
            self.error(pin, 'LIMIT', 'neighbors', node=0, direction='out', labels=[])
            self.assertEqual(ok(pin, 'neighbors', node=1, direction='in'), [[0, 'age', 1]])
            ok(client, 'begin', write=True)
            ok(client, 'add', edges=edges)
            self.error(client, 'LIMIT', 'commit')
            self.assertEqual(ok(client, 'status')['version'], 1024)
            self.assertEqual(ok(client, 'collect'), dict(count=0, forward=0, reverse=0, floor=1))
            ok(pin, 'abort')
            for _ in range(2):
                self.assertEqual(ok(client, 'collect'), dict(count=128, forward=128, reverse=128, floor=1024))
            self.assertEqual(ok(client, 'status')['intervals'], 32768 - 256)
            self.assertEqual(batch(client, ('add', edges)), 1025)

    def test_path_state_budget_with_unmatched_target(self):
        edges = [[0, 'a', node] for node in range(1, 66)]
        edges += [[node, 'a', dst] for node in range(1, 66) for dst in range(70, 134)]
        with Service(self.root) as service, service.client() as client:
            for index in range(0, len(edges), 64):
                batch(client, ('add', edges[index:index + 64]))
            ok(client, 'begin', write=False)
            self.error(client, 'LIMIT', 'paths', node=0, direction='out', max_hops=2, target=999)

    def test_frames_disconnect_expiry_and_exclusive_root(self):
        with Service(self.root, lifetime=0.3) as service, service.client() as client:
            contender = Service(self.root, transport=service.transport)
            try:
                self.assertEqual(contender.child.exit(None), 1)
                contender.child.stderr.seek(0)
                self.assertIn(b'directory lock', contender.child.stderr.read())
            finally:
                contender.__exit__(None, None, None)
            with service.client() as peer:
                ok(peer, 'begin', write=True)
                ok(peer, 'add', edges=[[0, 'a', 1]])
                peer.sock.sendall(b'x' * FRAME)
                self.assertIsNone(peer.frames.read(FRAME, 2))
            await_value(client, 'active_views', 0)
            with service.client() as peer:
                ok(peer, 'begin', write=True)
                peer.sock.sendall(b'{')

            await_value(client, 'active_views', 0)
            with service.client() as peer:
                ok(peer, 'begin', write=False)
            await_value(client, 'active_views', 0)
            ok(client, 'begin', write=True)
            ok(client, 'add', edges=[[0, 'a', 1]])
            await_value(client, 'active_views', 0)
            self.error(client, 'EXPIRED', 'commit')
            self.assertEqual(ok(client, 'begin', write=False)['version'], 0)

    def test_wait_exits_and_service_recovers(self):
        with Service(self.root, phase='commit_forward', hold=5.6) as service, service.client() as writer, service.client() as reader:
            ok(writer, 'begin', write=True)
            ok(writer, 'add', edges=[[0, 'a', 1]])
            ok(reader, 'begin', write=False)
            with concurrent.futures.ThreadPoolExecutor() as executor:
                pending = executor.submit(writer.request, 'commit')
                self.assertEqual(service.child.read()['barrier'], 'commit_forward')
                self.error(reader, 'DEADLINE', 'neighbors', node=0, direction='out')
                self.assertEqual(pending.result(timeout=8)['error']['code'], 'DEADLINE')
            reader.close()
            self.assertEqual(await_value(writer, 'active_views', 0)['version'], 0)
            self.assertEqual(batch(writer, ('add', [[0, 'a', 1]])), 1)

    def test_checkpoint_failure_blocks_writes(self):
        with Service(self.root) as service, service.client() as client:
            external = sqlite3.connect(self.root / 'graph.sqlite3', isolation_level=None)
            try:
                external.execute('BEGIN')
                external.execute('SELECT * FROM state').fetchall()
                self.assertEqual(batch(client, ('add', [[0, 'a', 1]])), 1)
                self.error(client, 'WRITE_BLOCKED', 'collect')
            finally:
                external.close()
            self.error(client, 'WRITE_BLOCKED', 'begin', write=True)
            self.assert_graph(client, 1, {(0, 'a', 1)})
        with Service(self.root) as service, service.client() as client:
            self.assertEqual(batch(client, ('add', [[1, 'a', 2]])), 2)

    def test_concurrent_pins_and_reclamation(self):
        log = []
        try:
            run_round(self.root, make_plan(), choose_transport(), log, extra_checks=True)
        finally:
            for entry in log:
                print(entry)

    def test_sigkill_recovery(self):
        old = {(0, 'a', 1), (1, 'M', 2), (2, 'b', 3)}
        new = old - {(1, 'M', 2), (2, 'b', 3)}
        for phase, collect, durable in (('commit_forward:2', False, False), ('after_commit:2', False, True),
                                        ('collect_forward', True, False)):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory(prefix='crash-') as tmp:
                root = Path(tmp) / 'db'
                with Service(root, phase=phase) as service, service.client() as client:
                    self.assertEqual(batch(client, ('add', sorted(old))), 1)
                    ok(client, 'begin', write=True)
                    ok(client, 'remove', edges=sorted(old - new))
                    if collect:
                        self.assertEqual(ok(client, 'commit')['version'], 2)
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        future = executor.submit(client.request, 'collect' if collect else 'commit')
                        barrier = service.child.read()
                        self.assertEqual(barrier, {'barrier': phase.split(':')[0], 'pid': service.child.proc.pid})
                        self.assertEqual(service.child.exit(signal.SIGKILL), -signal.SIGKILL)
                        self.assertEqual(future.result(timeout=8)['error']['code'], 'CONNECTION' if collect else 'COMMIT_UNKNOWN')
                with Service(root) as service, service.client() as client:
                    version = 2 if durable or collect else 1
                    self.assert_graph(client, version, new if version == 2 else old)
                    self.assertEqual(ok(client, 'status')['intervals'], 3)
                    self.assertEqual(ok(client, 'collect')['count'], 2 if version == 2 else 0)
                    self.assertEqual(batch(client, ('add', [[3, 'new', 4]])), version + 1)

    def test_corruption_refused_and_preserved(self):
        for physical in (True, False):
            with self.subTest(physical=physical), tempfile.TemporaryDirectory(prefix='corrupt-') as tmp:
                root = Path(tmp) / 'db'
                with Service(root) as service, service.client() as client:
                    batch(client, ('add', [[0, 'a', 1]]))
                path = root / 'graph.sqlite3'
                with sqlite3.connect(path) as db:
                    if not physical:
                        db.execute('DELETE FROM reverse')
                        db.commit()
                        self.assertEqual(db.execute('PRAGMA integrity_check').fetchone(), ('ok',))
                db.close()
                if physical:
                    with path.open('r+b') as damaged:
                        damaged.write(b'Invalid SQLite!!')
                before = hashlib.sha256(path.read_bytes()).digest()
                rejected = Service(root)
                try:
                    self.assertEqual(rejected.child.exit(None), 1)
                    self.assertEqual(rejected.child.proc.stdout.read(), b'')
                    rejected.child.stderr.seek(0)
                    reason = rejected.child.stderr.read()
                    self.assertIn(b'SQLite recovery and graph validation', reason)
                    if not physical:
                        self.assertIn(b'graph mirror mismatch', reason)
                finally:
                    rejected.__exit__(None, None, None)
                self.assertEqual(hashlib.sha256(path.read_bytes()).digest(), before)
