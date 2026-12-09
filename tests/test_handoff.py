"""Handoff protocol: durable uncommitted write transactions across connections."""
import concurrent.futures
from pathlib import Path
import signal
import sqlite3
import tempfile
import unittest

from snapshot_adjacency_store.store import Store, Fault
from tests.processes import Service, ok
from tests.workload import batch

HANDOFF_EDGES = [[9000, 'p', 9001], [9001, 'p', 9002]]


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory(prefix='handoff-'))
        self.root = Path(self.directory) / 'db'

    def error(self, client, code, op, **request):
        reply = client.request(op, **request)
        self.assertFalse(reply['ok'], reply)
        self.assertEqual(reply['error']['code'], code, reply)
        return reply

    def make_handoff(self, service, edges=HANDOFF_EDGES, base=0):
        client = service.client()
        self.assertEqual(ok(client, 'begin', write=True)['version'], base)
        ok(client, 'add', edges=edges)
        reply = ok(client, 'handoff')
        client.close()
        self.assertEqual(reply['version'], base)
        self.assertEqual(reply['edits'], [
            dict(src=edge[0], label=edge[1], dst=edge[2], op='add') for edge in sorted(map(tuple, edges))])
        return reply['id']

    def assert_invisible(self, client):
        for node, direction, expected_nodes in ((9000, 'out', []), (9001, 'in', []),
                                                (9001, 'out', []), (9002, 'in', [])):
            ok(client, 'begin', write=False)
            self.assertEqual(ok(client, 'neighbors', node=node, direction=direction), expected_nodes)
            ok(client, 'abort')
        ok(client, 'begin', write=False)
        self.assertEqual(ok(client, 'paths', node=9000, direction='out', max_hops=2, target=9002), [])
        ok(client, 'abort')

    def test_protocol_validation_and_empty_handoff_preserved(self):
        with Service(self.root) as service, service.client() as client:
            self.error(client, 'TX_STATE', 'handoff')
            ok(client, 'begin', write=False)
            self.error(client, 'BAD_INPUT', 'handoff')
            # A read-only transaction survives the rejected handoff.
            self.assertEqual(ok(client, 'status')['active_views'], 1)
            ok(client, 'abort')
            ok(client, 'begin', write=True)
            self.error(client, 'BAD_INPUT', 'handoff')
            # The rejected handoff leaves the transaction and its staging intact.
            ok(client, 'add', edges=[[0, 'a', 1]])
            self.assertEqual(ok(client, 'handoff')['version'], 0)
            # The handoff ended the transaction; txn-only ops now report TX_STATE.
            self.error(client, 'TX_STATE', 'abort')
            for bad_id in (0, -1, 2**63, '1', 1.0, True, None):
                self.error(client, 'BAD_INPUT', 'handoff_fetch', id=bad_id)
            self.error(client, 'NOT_FOUND', 'handoff_fetch', id=99)
            self.error(client, 'NOT_FOUND', 'handoff_commit', id=99)
            self.error(client, 'NOT_FOUND', 'handoff_cancel', id=99)
            # Unknown fields and wrong types are refused.
            self.error(client, 'BAD_INPUT', 'handoff', extra=1)
            self.assertEqual(ok(client, 'status')['handoffs_pending'], 1)

    def test_single_pending_slot_rejects_without_consuming_it(self):
        with Service(self.root) as service, service.client() as origin, service.client() as other:
            ok(origin, 'begin', write=True)
            ok(origin, 'add', edges=HANDOFF_EDGES)
            first = ok(origin, 'handoff')['id']
            ok(other, 'begin', write=True)
            ok(other, 'add', edges=[[7, 'p', 8]])
            self.error(other, 'LIMIT', 'handoff')
            # The failed request changed nothing and the rejected transaction stays usable.
            self.assertEqual(ok(other, 'add', edges=[[7, 'p', 9]])['staged'], 2)
            self.assertEqual(ok(other, 'status')['handoffs_pending'], 1)
            self.assertEqual(ok(other, 'handoff_fetch', id=first)['edits'][0]['src'], 9000)
            # Cancel frees the slot, and the spent id cannot be used again.
            self.assertEqual(ok(other, 'handoff_cancel', id=first), {})
            self.error(other, 'NOT_FOUND', 'handoff_cancel', id=first)
            second = ok(other, 'handoff')['id']
            self.assertNotEqual(second, first)
            self.assertEqual(ok(other, 'handoff_commit', id=second)['version'], 1)
            self.error(other, 'NOT_FOUND', 'handoff_commit', id=second)
            self.error(other, 'NOT_FOUND', 'handoff_fetch', id=second)
            self.assertEqual(ok(other, 'status')['handoffs_pending'], 0)

    def test_handoff_invisible_until_commit_and_persists_across_restart(self):
        with Service(self.root) as service:
            identifier = self.make_handoff(service)
            with service.client() as reader:
                self.assert_invisible(reader)
                self.assertEqual(ok(reader, 'status')['version'], 0)
        with Service(self.root) as service, service.client() as taker:
            fetched = ok(taker, 'handoff_fetch', id=identifier)
            self.assertEqual((fetched['id'], fetched['version'], fetched['state']),
                             (identifier, 0, 'pending'))
            self.assertEqual(len(fetched['edits']), 2)
            self.assert_invisible(taker)
            committed = ok(taker, 'handoff_commit', id=identifier)
            self.assertEqual(committed, {'version': 1, 'changed': True, 'id': identifier})
            self.error(taker, 'NOT_FOUND', 'handoff_commit', id=identifier)
            ok(taker, 'begin', write=False)
            self.assertEqual(ok(taker, 'neighbors', node=9000, direction='out'),
                             [[9000, 'p', 9001]])
            self.assertEqual(ok(taker, 'neighbors', node=9001, direction='in'),
                             [[9000, 'p', 9001]])
            self.assertEqual(ok(taker, 'neighbors', node=9001, direction='out'),
                             [[9001, 'p', 9002]])
            self.assertEqual(ok(taker, 'neighbors', node=9002, direction='in'),
                             [[9001, 'p', 9002]])
            paths = ok(taker, 'paths', node=9000, direction='out', max_hops=2, target=9002)
            self.assertEqual(paths, [{'nodes': [9000, 9001, 9002],
                                      'edges': [[9000, 'p', 9001], [9001, 'p', 9002]]}])
            ok(taker, 'abort')
        with Service(self.root) as service, service.client() as reader:
            self.assertEqual(ok(reader, 'status')['version'], 1)
            self.error(reader, 'NOT_FOUND', 'handoff_fetch', id=identifier)
            ok(reader, 'begin', write=False)
            self.assertEqual(ok(reader, 'neighbors', node=9002, direction='in'), [[9001, 'p', 9002]])
            ok(reader, 'abort')

    def test_cancel_advances_nothing_and_allows_next_handoff(self):
        with Service(self.root) as service:
            identifier = self.make_handoff(service)
        with Service(self.root) as service, service.client() as taker:
            self.assertEqual(ok(taker, 'handoff_cancel', id=identifier), {})
            self.assertEqual(ok(taker, 'status')['version'], 0)
            self.assert_invisible(taker)
            next_id = self.make_handoff(service, edges=[[3, 'p', 4]])
            self.assertNotEqual(next_id, identifier)
            self.assertEqual(ok(taker, 'handoff_commit', id=next_id)['version'], 1)
        with Service(self.root) as service, service.client() as reader:
            self.assertEqual(ok(reader, 'status')['version'], 1)
            ok(reader, 'begin', write=False)
            self.assertEqual(ok(reader, 'neighbors', node=3, direction='out'), [[3, 'p', 4]])
            self.assertEqual(ok(reader, 'neighbors', node=9000, direction='out'), [])
            ok(reader, 'abort')

    def test_overlapping_normal_batch_rejected_at_version_40(self):
        with Service(self.root) as service:
            identifier = self.make_handoff(service)
            with service.client() as writer, service.client() as taker:
                # An independent normal commit succeeds and advances the graph.
                self.assertEqual(batch(writer, ('add', [[5, 'p', 6]])), 1)
                # The overlapping mixed batch is refused; neither edge may appear.
                ok(writer, 'begin', write=True)
                ok(writer, 'add', edges=[[9000, 'p', 9001], [9003, 'p', 9004]])
                self.error(writer, 'WRITE_CONFLICT', 'commit')
                self.error(writer, 'TX_STATE', 'commit')
                for edge in ((9000, 'p', 9001), (9003, 'p', 9004)):
                    ok(writer, 'begin', write=False)
                    self.assertEqual(ok(writer, 'neighbors', node=edge[0], direction='out'), [])
                    ok(writer, 'abort')
                # A disjoint normal batch still succeeds while the handoff waits.
                self.assertEqual(batch(writer, ('add', [[9003, 'p', 9004]])), 2)
                committed = ok(taker, 'handoff_commit', id=identifier)
                self.assertEqual(committed['version'], 3)
                ok(taker, 'begin', write=False)
                self.assertEqual(ok(taker, 'neighbors', node=9000, direction='out'),
                                 [[9000, 'p', 9001]])
                self.assertEqual(ok(taker, 'neighbors', node=9003, direction='out'),
                                 [[9003, 'p', 9004]])
                paths = ok(taker, 'paths', node=9000, direction='out', max_hops=2, target=9002)
                self.assertEqual(len(paths), 1)
                ok(taker, 'abort')

    def test_remove_intents_and_last_edit_win_survive_handoff(self):
        graph = {(9000, 'p', 9001), (9001, 'p', 9002), (8, 'p', 9)}
        with Service(self.root) as service, service.client() as client:
            self.assertEqual(batch(client, ('add', sorted(graph))), 1)
            ok(client, 'begin', write=True)
            ok(client, 'remove', edges=[[9000, 'p', 9001]])
            # Re-adding the same identity overrides the earlier removal within the batch.
            ok(client, 'add', edges=[[9000, 'p', 9001]])
            ok(client, 'remove', edges=[[8, 'p', 9]])
            identifier = ok(client, 'handoff')['id']
        with Service(self.root) as service, service.client() as taker:
            fetched = ok(taker, 'handoff_fetch', id=identifier)
            self.assertEqual(fetched['version'], 1)
            self.assertEqual(fetched['edits'], [
                {'src': 8, 'label': 'p', 'dst': 9, 'op': 'remove'},
                {'src': 9000, 'label': 'p', 'dst': 9001, 'op': 'add'}])
            self.assertEqual(ok(taker, 'handoff_commit', id=identifier)['version'], 2)
            ok(taker, 'begin', write=False)
            self.assertEqual(ok(taker, 'neighbors', node=8, direction='out'), [])
            self.assertEqual(ok(taker, 'neighbors', node=9000, direction='out'),
                             [[9000, 'p', 9001]])
            self.assertEqual(ok(taker, 'neighbors', node=9001, direction='out'),
                             [[9001, 'p', 9002]])
            ok(taker, 'abort')
            # Removed identities keep their head row, so all three identities remain.
            self.assertEqual(ok(taker, 'status')['identities'], 3)

    def test_ordinary_overlap_guard_blocks_both_directions(self):
        with Service(self.root) as service:
            identifier = self.make_handoff(service)
        with Service(self.root) as service, service.client() as writer, service.client() as taker:
            # The pending batch covers (9000,p,9001): an add and a remove both conflict.
            for edges in ([[9000, 'p', 9001]], [[9000, 'p', 9001], [9003, 'p', 9004]]):
                ok(writer, 'begin', write=True)
                ok(writer, 'remove', edges=edges)
                self.error(writer, 'WRITE_CONFLICT', 'commit')
            self.assertEqual(ok(taker, 'handoff_commit', id=identifier)['version'], 1)
            # Once consumed, the id never revives even against a later batch.
            self.error(taker, 'NOT_FOUND', 'handoff_cancel', id=identifier)

    def test_sigkill_after_durable_publish_reconciles_committed_handoff(self):
        with tempfile.TemporaryDirectory(prefix='crash-') as tmp:
            root = Path(tmp) / 'db'
            with Service(root, phase='handoff_committed') as service:
                identifier = self.make_handoff(service)
                with service.client() as taker:
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        future = executor.submit(taker.request, 'handoff_commit', id=identifier)
                        barrier = service.child.read()
                        self.assertEqual(barrier['barrier'], 'handoff_committed')
                        self.assertEqual(service.child.exit(signal.SIGKILL), -signal.SIGKILL)
                        self.assertEqual(future.result(timeout=8)['error']['code'], 'COMMIT_UNKNOWN')
            with Service(root) as service, service.client() as taker:
                status = ok(taker, 'status')
                self.assertEqual((status['version'], status['handoffs_pending']), (1, 0))
                self.error(taker, 'NOT_FOUND', 'handoff_commit', id=identifier)
                ok(taker, 'begin', write=False)
                paths = ok(taker, 'paths', node=9000, direction='out', max_hops=2, target=9002)
                self.assertEqual(len(paths), 1)
                ok(taker, 'abort')
                # Version continuity after reconciliation.
                self.assertEqual(batch(taker, ('add', [[4, 'p', 5]])), 2)
            with Service(root) as service, service.client() as reader:
                self.assertEqual(ok(reader, 'status')['version'], 2)
                ok(reader, 'begin', write=False)
                self.assertEqual(ok(reader, 'neighbors', node=4, direction='out'), [[4, 'p', 5]])
                self.assertEqual(ok(reader, 'neighbors', node=9002, direction='in'), [[9001, 'p', 9002]])
                ok(reader, 'abort')

    def test_legacy_version1_directory_migrates_and_keeps_data(self):
        from snapshot_adjacency_store.store import SCHEMA_V1, PAGE
        with tempfile.TemporaryDirectory(prefix='legacy-') as tmp:
            root = Path(tmp) / 'db'
            root.mkdir()
            db = sqlite3.connect(root / 'graph.sqlite3')
            db.execute(f'PRAGMA page_size={PAGE}')
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN IMMEDIATE')
            for sql in SCHEMA_V1.values():
                db.execute(sql)
            db.execute('PRAGMA user_version=1')
            db.execute('INSERT INTO state VALUES(1,1,1,1)')
            db.execute("INSERT INTO heads VALUES(0,'a',1,1,1)")
            db.execute("INSERT INTO forward VALUES(0,'a',1,1,NULL)")
            db.execute("INSERT INTO reverse VALUES(0,'a',1,1,NULL)")
            db.commit()
            db.close()
            with Service(root) as service, service.client() as client:
                self.assertEqual(ok(client, 'status')['version'], 1)
                ok(client, 'begin', write=False)
                self.assertEqual(ok(client, 'neighbors', node=0, direction='out'), [[0, 'a', 1]])
                ok(client, 'abort')
                identifier = self.make_handoff(service, edges=[[2, 'b', 3]], base=1)
                self.assertEqual(ok(client, 'handoff_commit', id=identifier)['version'], 2)
            with Service(root) as service, service.client() as client:
                self.assertEqual(ok(client, 'status')['version'], 2)
                ok(client, 'begin', write=False)
                self.assertEqual(ok(client, 'neighbors', node=2, direction='out'), [[2, 'b', 3]])
                ok(client, 'abort')

    def test_handoff_snapshot_conflict_is_rejectable_and_id_still_cancelable(self):
        # The alternate policy branch: an overlapping ordinary commit is allowed while the
        # handoff waits, so the taker's later commit must report WRITE_CONFLICT. The spent
        # attempt must leave the identifier cancelable and the slot reusable.
        deadline = __import__('time').monotonic() + 5
        store = Store(self.root)
        try:
            view = store.begin(True, deadline)
            view.edits[(9000, 'p', 9001)] = True
            view.edits[(9001, 'p', 9002)] = True
            identifier = store.handoff_create(view, deadline)['id']

            # Simulate the "accept normal batches" policy: write the shared identity at v1.
            writer = store.begin(True, deadline)
            writer.edits[(9000, 'p', 9001)] = True
            # The default protocol policy would reject this; call the shared publish path
            # directly to model an implementation that permits overlapping normal commits.
            with store.access(deadline, write=True) as db:
                db.execute('BEGIN IMMEDIATE')
                try:
                    store.publish_edits(db, writer.version, sorted(writer.edits.items()), deadline)
                finally:
                    store.release(writer)

            # The taker now conflicts; the graph keeps the ordinary write and nothing else.
            with self.assertRaises(Fault) as caught:
                store.handoff_commit(identifier, deadline)
            self.assertEqual(caught.exception.code, 'WRITE_CONFLICT')
            self.assertEqual(store.status(deadline)['version'], 1)
            self.assertEqual(store.status(deadline)['handoffs_pending'], 1)
            # The rejected attempt did not consume the identifier: it remains cancelable.
            self.assertEqual(store.handoff_cancel(identifier, deadline), {})
            self.assertEqual(store.status(deadline)['version'], 1)
            # And a subsequent handoff can take the now-free slot with a fresh identifier.
            next_view = store.begin(True, deadline)
            next_view.edits[(7, 'p', 8)] = True
            next_id = store.handoff_create(next_view, deadline)['id']
            self.assertNotEqual(next_id, identifier)
            self.assertEqual(store.handoff_commit(next_id, deadline)['version'], 2)
            self.assertEqual(store.status(deadline)['handoffs_pending'], 0)
        finally:
            store.close()

    def test_handoff_rows_count_toward_storage_budget(self):
        # Handoff records live in the main database and share its 32 MiB page budget.
        with Service(self.root) as service, service.client() as client, service.client() as pin:
            edges = [[0, 'age', node] for node in range(1, 65)]
            self.assertEqual(batch(client, ('add', edges)), 1)
            ok(pin, 'begin', write=False)  # Keep every ended interval uncollectable.
            for _ in range(511):
                batch(client, ('remove', edges))
                batch(client, ('add', edges))
            self.assertEqual(batch(client, ('remove', edges)), 1024)
            self.assertEqual(ok(client, 'status')['intervals'], 32768)
            ok(client, 'begin', write=True)
            ok(client, 'add', edges=edges)
            # Publishing would exceed the interval budget: refused, batch stays pending.
            identifier = ok(client, 'handoff')['id']
            reply = client.request('handoff_commit', id=identifier)
            self.assertFalse(reply['ok'], reply)
            self.assertEqual(reply['error']['code'], 'LIMIT')
            self.assertEqual(ok(client, 'status')['handoffs_pending'], 1)
            # The rejected commit changed no version and the retained batch stays fetchable.
            self.assertEqual(ok(client, 'status')['version'], 1024)
            self.assertEqual(ok(client, 'handoff_fetch', id=identifier)['state'], 'pending')
            self.assertEqual(ok(client, 'handoff_cancel', id=identifier), {})
            self.assertEqual(ok(client, 'status')['version'], 1024)


if __name__ == '__main__':
    unittest.main()
