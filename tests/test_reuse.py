"""Offline regression for slot-reuse capacity, five-connection concurrency
ordering, atomic rejection, v1 directory migration and SIGKILL recovery."""
import signal
import sqlite3
import tempfile
import unittest
from pathlib import Path

from snapshot_adjacency_store import store
from tests.processes import Service, choose_transport, ok
from tests import reuse_scenario as rs


class ReuseScenario(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory(prefix='reuse-test-'))
        self.root = Path(self.directory)
        self.transport = choose_transport()
        self.logs = []

    def test_five_connection_scenario_full_ordering(self):
        result = rs.run_five_connection_scenario(
            self.root / 'scenario', transport=self.transport, log=self.logs)
        self.assertEqual(result['t3_outcome'], 'v132_confirmed', result)
        self.assertEqual(result['final_status']['version'], 132)
        self.assertEqual(result['disk']['state'], (132, 8192, 8191))

    def test_capacity_rejection_when_no_reusable_slots(self):
        rs.run_capacity_rejection(self.root / 'capacity',
                                  transport=self.transport, log=self.logs)

    def test_crash_before_durable_commit_replays_v130(self):
        report = rs.run_crash_replay(
            self.root / 'crash-before', 'commit_forward',
            transport=self.transport, log=self.logs)
        self.assertEqual(report['recovered_status']['version'], 129)
        self.assertEqual(report['disk']['state'], (131, 8192, 8192))

    def test_crash_after_durable_commit_before_reply(self):
        report = rs.run_crash_replay(
            self.root / 'crash-after', 'after_commit',
            transport=self.transport, log=self.logs)
        self.assertEqual(report['recovered_status']['version'], 130)
        self.assertEqual(report['disk']['state'], (131, 8192, 8192))

    def test_legacy_v1_data_directory_opens_directly(self):
        root = self.root / 'legacy'
        root.mkdir()
        db = sqlite3.connect(root / 'graph.sqlite3')
        try:
            db.execute('PRAGMA page_size=4096')
            db.execute('PRAGMA journal_mode=WAL')
            for sql in store.SCHEMA_V1.values():
                db.execute(sql)
            db.execute('PRAGMA user_version=1')
            db.execute('INSERT INTO state VALUES(1,1,2,2)')
            for edge in ((0, 'p', 1), (1, 'p', 2)):
                db.execute('INSERT INTO heads VALUES(?,?,?,1,1)', edge)
                for table in ('forward', 'reverse'):
                    db.execute(f'INSERT INTO {table}(src,label,dst,born) VALUES(?,?,?,1)', edge)
            db.commit()
        finally:
            db.close()
        # The new service must migrate and validate the untouched v1 directory.
        with Service(root, transport=self.transport, log=self.logs) as service, service.client() as c:
            status = ok(c, 'status')
            self.assertEqual((status['version'], status['identities'], status['intervals'],
                              status['retired']), (1, 2, 2, 0), status)
            self.assertEqual(ok(c, 'begin', write=False)['version'], 1)
            self.assertEqual(ok(c, 'neighbors', node=0, direction='out'), [[0, 'p', 1]])
            ok(c, 'abort')
            # Reuse flag is accepted on a migrated directory and works.
            ok(c, 'begin', write=True)
            ok(c, 'add', edges=[[5, 'p', 6]])
            self.assertEqual(ok(c, 'commit', reuse=True), {'version': 2, 'changed': True})
            self.assertEqual(ok(c, 'status')['retired'], 0)
        db = sqlite3.connect(root / 'graph.sqlite3')
        try:
            self.assertEqual(db.execute('PRAGMA user_version').fetchone()[0], 2)
            self.assertEqual(db.execute("SELECT count(*) FROM sqlite_schema WHERE name='retired'").fetchone()[0], 1)
        finally:
            db.close()


if __name__ == '__main__':
    unittest.main()
