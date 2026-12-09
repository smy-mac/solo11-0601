"""Regression tests for the atomic node-merge operation and its acceptance flow."""
import tempfile
import threading
import unittest
from pathlib import Path

from tests.merge_scenario import (
    INDEPENDENT_EDGE,
    Timeline,
    barrier_fifo,
    batch_commit,
    merge_transform,
    query_sweep,
    release_barrier,
    run_capacity_checks,
    run_crash_case,
    run_merge_drill,
)
from tests.processes import Service, choose_transport, ok
from tests.workload import expected, make_plan


class MergeIntegration(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory(prefix='merge-test-'))
        self.base = Path(self.directory)
        self.transport = choose_transport()
        self.log = []

    def error(self, client, code, op, **request):
        actual = client.request(op, **request)
        self.assertFalse(actual['ok'], actual)
        self.assertEqual(actual['error']['code'], code, actual)
        return actual

    def test_merge_semantics_dedup_pins_and_restart(self):
        graph = {
            (9000, 'p', 10000), (9000, 'p', 10001),
            (9000, 'q', 9000),            # both endpoints move -> (9001,q,9001)
            (9000, 't', 9001),            # -> (9001,t,9001)
            (9001, 't', 9000),            # collapses with the previous t edge
            (9001, 'p', 10000),           # identical target already live -> one edge
            (9001, 'keep', 2),            # unrelated edge on the kept node stays
            (1, 'out', 9000),             # external source -> (1,out,9001)
            (9000, 'in', 3),              # external target <- (9001,in,3)
            (9001, 'other', 9001),        # unrelated kept self-loop stays
        }
        nodes = [9000, 9001, 10000, 10001, 1, 2, 3]
        with Service(self.base / 'db', transport=self.transport, log=self.log) as service, \
                service.client() as client, service.client() as old:
            self.assertEqual(batch_commit(client, ('add', sorted(graph))), 1)
            self.assertEqual(old.request('begin', write=False)['result']['version'], 1)

            # Input validation: same node, bad node, wrong type, unknown field.
            self.error(client, 'BAD_INPUT', 'merge', remove=9000, keep=9000)
            self.error(client, 'BAD_INPUT', 'merge', remove=2**31, keep=9001)
            self.error(client, 'BAD_INPUT', 'merge', remove='9000', keep=9001)
            raw = client.exchange(b'{"op":"merge","remove":9000,"keep":9001,"extra":1}\n')
            self.assertEqual(raw['error']['code'], 'BAD_INPUT', raw)
            # Common field aliases are accepted and an isolated pair is unchanged.
            alias = client.request('merge', **{'from': 4242, 'to': 4243})
            self.assertEqual(alias, {'ok': True, 'result': {
                'version': 1, 'changed': False, 'remove': 4242, 'keep': 4243,
                'moved': 0, 'targets': 0, 'added_identities': 0,
                'added_intervals': 0, 'dedup': 0}}, alias)

            result = ok(client, 'merge', remove=9000, keep=9001)
            self.assertEqual(result, {
                'version': 2, 'changed': True, 'remove': 9000, 'keep': 9001,
                'moved': 7, 'targets': 6, 'added_identities': 5,
                'added_intervals': 5, 'dedup': 2}, result)
            merged = merge_transform(graph, 9000, 9001)
            # 10 edges lose two duplicates: the two t-cross edges collapse to one
            # self-loop and the migrated p-10000 edge joins the existing one.
            self.assertEqual(len(merged), 8)

            # New view at version 2 sees the whole merged graph consistently.
            self.assertEqual(client.request('begin', write=False)['result']['version'], 2)
            query_sweep(client, merged, nodes, Timeline(), 'unit-new')
            self.assertEqual(ok(client, 'neighbors', node=9000, direction='out'), [])
            self.assertEqual(ok(client, 'neighbors', node=9000, direction='in'), [])
            self.assertEqual(ok(client, 'neighbors', node=9001, direction='out', labels=['t']),
                             [[9001, 't', 9001]])
            self.assertEqual(ok(client, 'neighbors', node=9001, direction='out', labels=['q']),
                             [[9001, 'q', 9001]])
            self.assertEqual(ok(client, 'neighbors', node=9001, direction='out', labels=['p']),
                             [[9001, 'p', 10000], [9001, 'p', 10001]])
            self.assertEqual(ok(client, 'neighbors', node=9001, direction='out', labels=['keep']),
                             [[9001, 'keep', 2]])
            self.assertEqual(ok(client, 'neighbors', node=9001, direction='out', labels=['other']),
                             [[9001, 'other', 9001]])
            self.assertEqual(ok(client, 'neighbors', node=1, direction='out'), [[1, 'out', 9001]])
            self.assertEqual(ok(client, 'neighbors', node=3, direction='in'), [[9001, 'in', 3]])
            self.assertEqual(ok(client, 'commit'), {'version': 2, 'changed': False})

            # The pinned version-1 view still reads the old graph via 9000.
            query_sweep(old, graph, nodes, Timeline(), 'unit-old')
            self.assertEqual(ok(old, 'neighbors', node=9000, direction='out', labels=['t']),
                             [[9000, 't', 9001]])
            self.assertEqual(ok(old, 'neighbors', node=9000, direction='in', labels=['t']),
                             [[9001, 't', 9000]])
            old_chain = ok(old, 'paths', node=10000, direction='in', max_hops=1)
            self.assertIn({'nodes': [10000, 9000], 'edges': [[9000, 'p', 10000]]}, old_chain)
            self.assertIn({'nodes': [10000, 9001], 'edges': [[9001, 'p', 10000]]}, old_chain)
            self.assertEqual(ok(old, 'abort'), {})

            # Merging an isolated node after the merge reports unchanged.
            empty = ok(client, 'merge', remove=555, keep=9001)
            self.assertFalse(empty['changed'])
            self.assertEqual(empty['version'], 2)
            status = ok(client, 'status')
            self.assertEqual((status['version'], status['identities'], status['intervals']),
                             (2, 15, 15))
            drained = ok(client, 'collect')
            self.assertEqual((drained['count'], drained['forward'], drained['reverse']), (7, 7, 7))

        # The existing data directory opens directly in a fresh process and the
        # merged result survives restart with full validation.
        with Service(self.base / 'db', transport=self.transport, log=self.log) as service, \
                service.client() as client:
            status = ok(client, 'status')
            self.assertEqual(status['version'], 2)
            self.assertEqual(status['identities'], 15)
            self.assertEqual(status['intervals'], 8)
            self.assertEqual(client.request('begin', write=False)['result']['version'], 2)
            self.assertEqual(ok(client, 'neighbors', node=9000, direction='out'), [])
            self.assertEqual(ok(client, 'neighbors', node=9001, direction='out', labels=['t']),
                             [[9001, 't', 9001]])
            self.assertEqual(ok(client, 'commit'), {'version': 2, 'changed': False})

    def test_merge_barrier_basis_includes_paused_writes_and_conflicts_stale_tx(self):
        root = self.base / 'barrier-db'
        fifo = self.base / 'release.fifo'
        with barrier_fifo(fifo):
            with Service(root, transport=self.transport, phase='merge_plan',
                         release_fifo=str(fifo), log=self.log) as service, \
                    service.client() as control, service.client() as stale, \
                    service.client() as merger, service.client() as during:
                self.assertEqual(batch_commit(control, ('add', [
                    [9000, 'p', 10000], [9000, 'q', 1], [2, 'q', 9000]])), 1)
                # A long-lived write transaction based at version 1 stages an
                # edit to an identity the merge will migrate.
                self.assertEqual(stale.request('begin', write=True)['result']['version'], 1)
                self.assertEqual(stale.request('remove', edges=[[9000, 'p', 10000]])['result'],
                                 {'staged': 1})
                box = {}

                def call_merge():
                    box['reply'] = merger.request('merge', remove=9000, keep=9001)

                thread = threading.Thread(target=call_merge, daemon=True)
                thread.start()
                barrier = service.child.read(timeout=30)
                self.assertEqual(barrier, {'barrier': 'merge_plan', 'pid': service.child.proc.pid})

                # Confirmed while the merge is paused: must enter the merge basis.
                self.assertEqual(batch_commit(during, ('add', [[9000, 'during', 7]])), 2)
                release_barrier(fifo)
                thread.join(timeout=20)
                self.assertFalse(thread.is_alive())
                reply = box['reply']
                self.assertTrue(reply['ok'], reply)
                self.assertEqual(reply['result']['version'], 3)
                self.assertEqual(reply['result']['moved'], 4)  # 3 setup 9000 edges + during edge

                # The stale version-1 writer intersects the merge and is rejected
                # as a whole batch; its removal never lands.
                conflict = stale.request('commit')
                self.assertFalse(conflict['ok'])
                self.assertEqual(conflict['error']['code'], 'WRITE_CONFLICT', conflict)

                self.assertEqual(control.request('begin', write=False)['result']['version'], 3)
                self.assertEqual(ok(control, 'neighbors', node=9000, direction='out'), [])
                self.assertEqual(ok(control, 'neighbors', node=9001, direction='out', labels=['p']),
                                 [[9001, 'p', 10000]])
                self.assertEqual(ok(control, 'neighbors', node=9001, direction='out', labels=['during']),
                                 [[9001, 'during', 7]])
                self.assertEqual(ok(control, 'neighbors', node=1, direction='in', labels=['q']),
                                 [[9001, 'q', 1]])
                self.assertEqual(ok(control, 'neighbors', node=2, direction='out', labels=['q']),
                                 [[2, 'q', 9001]])
                self.assertEqual(ok(control, 'commit'), {'version': 3, 'changed': False})
                during.close()
                merger.close()

    def test_merge_capacity_rejections_are_atomic(self):
        report = run_capacity_checks(self.base / 'capacity', self.transport, self.log)
        self.assertTrue(report['identity_cap']['passed'])
        self.assertEqual(report['identity_cap']['rejected']['code'], 'LIMIT')
        self.assertTrue(report['interval_cap']['passed'])
        self.assertEqual(report['interval_cap']['rejected']['code'], 'LIMIT')

    def test_full_drill_scenario_once(self):
        plan = make_plan()
        record = run_merge_drill(self.base / 'drill' / 'db', plan, self.transport, self.log, 0)
        self.assertEqual(record['workload_counts'],
                         dict(batches=32, conflicts=16, queries=128, collections=32))
        self.assertTrue(record['ordering']['foreground_before_release'])
        self.assertTrue(record['ordering']['merge_reply_after_release'])
        self.assertEqual(record['reclaimed'], 166)
        self.assertEqual(record['final_status']['version'], 45)
        self.assertEqual(record['final_status']['identities'], 844)
        self.assertEqual(record['final_status']['intervals'], 710)
        self.assertEqual(record['service_exit_code'], 0)

    def test_sigkill_replay_at_both_merge_points(self):
        plan = make_plan()
        for case in ('plan', 'commit'):
            with self.subTest(case=case):
                summary = run_crash_case(case, self.base / 'crashes', plan, self.transport, self.log)
                self.assertTrue(summary['passed'], summary)
                self.assertEqual(summary['kill_code'], -9)
                self.assertEqual(summary['after_edit_version'], 46)
                self.assertEqual(summary['final_readback']['version'], 46)
                self.assertFalse(summary['merge_call_reply_after_kill']['ok'])


if __name__ == '__main__':
    unittest.main()
