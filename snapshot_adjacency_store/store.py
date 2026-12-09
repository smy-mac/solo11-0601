"""Logical graph versions over short, coordinated SQLite transactions."""
import contextlib
import fcntl
import os
import re
import sqlite3
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path

PAGE = 4096
PAGES = 8192
MAIN_BYTES = PAGE * PAGES
# SQLite can pad a durable WAL commit to a sector boundary.
WAL_PADDING_FRAMES = (65536 + PAGE + 23) // (PAGE + 24)
WAL_BYTES = 32 + (PAGES + WAL_PADDING_FRAMES) * (PAGE + 24)
SHM_BYTES = 3 * 32768
IDENTITIES = 8192
INTERVALS = 32768
LABEL = re.compile(r'[A-Za-z_][A-Za-z0-9_]{0,31}', re.ASCII)
EDGE_CHECK = """CHECK(typeof(src)='integer' AND src BETWEEN 0 AND 2147483647
 AND typeof(dst)='integer' AND dst BETWEEN 0 AND 2147483647
 AND typeof(label)='text' AND length(CAST(label AS BLOB)) BETWEEN 1 AND 32
 AND length(label)=length(CAST(label AS BLOB))
 AND label GLOB '[A-Za-z_]*' AND label NOT GLOB '*[^A-Za-z0-9_]*')"""
ORDERS = {'forward': 'src,dst,label', 'reverse': 'dst,src,label'}
SCHEMA_V1 = {
    'state': "CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version>=0), identities INTEGER NOT NULL CHECK(identities>=0), intervals INTEGER NOT NULL CHECK(intervals>=0)) STRICT",
    'heads': f"CREATE TABLE heads(src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,last INTEGER NOT NULL CHECK(last>0),live INTEGER NOT NULL CHECK(live IN (0,1)),PRIMARY KEY(src,label,dst),{EDGE_CHECK}) STRICT, WITHOUT ROWID",
}
for _table, _order in ORDERS.items():
    SCHEMA_V1[_table] = f"""CREATE TABLE {_table}(src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,
    born INTEGER NOT NULL CHECK(born>0),end INTEGER CHECK(end>born),PRIMARY KEY({_order},born),{EDGE_CHECK}) STRICT, WITHOUT ROWID"""
SCHEMA_V1['ended'] = 'CREATE INDEX ended ON forward(end,src,dst,label,born) WHERE end IS NOT NULL'
SCHEMA = {
    'state': "CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version>=0), identities INTEGER NOT NULL CHECK(identities>=0), intervals INTEGER NOT NULL CHECK(intervals>=0), handoff_seq INTEGER NOT NULL CHECK(handoff_seq>=0)) STRICT",
    'heads': SCHEMA_V1['heads'],
    'handoffs': """CREATE TABLE handoffs(id INTEGER PRIMARY KEY,base INTEGER NOT NULL CHECK(base>=0),
    state TEXT NOT NULL CHECK(state IN ('pending','committed','canceled')),
    finished INTEGER CHECK(finished IS NULL OR finished>=base)) STRICT""",
    'handoff_edges': f"""CREATE TABLE handoff_edges(handoff INTEGER NOT NULL,position INTEGER NOT NULL,
    src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,desired INTEGER NOT NULL CHECK(desired IN (0,1)),
    PRIMARY KEY(handoff,position),{EDGE_CHECK}) STRICT, WITHOUT ROWID""",
    'handoff_pending': "CREATE UNIQUE INDEX handoff_pending ON handoffs(1) WHERE state='pending'",
}
for table, order in ORDERS.items():
    SCHEMA[table] = SCHEMA_V1[table]
SCHEMA['ended'] = SCHEMA_V1['ended']


class Fault(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def remaining(deadline):
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise Fault('DEADLINE', 'operation deadline exceeded')
    return seconds


class Windows:
    """Bounded writer-preferred physical access, independent of logical pins."""
    def __init__(self):
        self.condition = threading.Condition()
        self.readers = self.waiters = 0
        self.writer = False

    @contextlib.contextmanager
    def enter(self, write, deadline):
        with self.condition:
            self.waiters += int(write)
            try:
                while self.writer or (self.readers if write else self.waiters):
                    self.condition.wait(remaining(deadline))
                remaining(deadline)
                if write:
                    self.writer = True
                else:
                    self.readers += 1
            finally:
                self.waiters -= int(write)
                self.condition.notify_all()
        try:
            yield
        finally:
            with self.condition:
                if write:
                    self.writer = False
                else:
                    self.readers -= 1
                self.condition.notify_all()


@dataclass(eq=False)
class View:
    version: int
    write: bool
    expires: float
    edits: dict = field(default_factory=dict)
    busy: bool = False


class Store:
    def __init__(self, root, *, hook=None, lifetime=90):
        self.root = Path(root)
        self.path = self.root / 'graph.sqlite3'
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        self.windows = Windows()
        self.guard = threading.Lock()
        self.views = set()
        self.lifetime = lifetime
        self.hook = hook or (lambda phase: None)
        self.blocked = None
        phase = 'directory lock'
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            phase = 'directory format'
            names = {p.name for p in islice(self.root.iterdir(), 4)}
            fresh = not names
            if not fresh and (self.path.name not in names or names - {
                self.path.name, self.path.name + '-wal', self.path.name + '-shm'
            } or any(not (self.root / name).is_file() or (self.root / name).is_symlink() for name in names)):
                raise ValueError('unexpected data directory files')
            self.check_sizes()
            phase = 'SQLite recovery and graph validation'
            if not fresh:
                with contextlib.closing(self.connect(readonly=True)) as inspection:
                    self.validate(inspection, migrate=False)
            self.anchor = self.connect(create=fresh)
            if fresh:
                self.anchor.execute(f'PRAGMA page_size={PAGE}')
                self.enable_wal(self.anchor, initialize=True)
                self.anchor.execute('BEGIN IMMEDIATE')
                for sql in SCHEMA.values():
                    self.anchor.execute(sql)
                self.anchor.execute('PRAGMA user_version=2')
                self.anchor.execute('INSERT INTO state VALUES(1,0,0,0,0)')
                self.anchor.commit()
                self.validate(self.anchor)
            elif self.anchor.execute('PRAGMA user_version').fetchone()[0] == 1:
                self.migrate(self.anchor)
                self.validate(self.anchor)
            else:
                self.validate(self.anchor)
            self.reconcile_handoffs(self.anchor)
            phase = 'startup WAL checkpoint'
            self.checkpoint(self.anchor)
        except BaseException as exc:
            try:
                if hasattr(self, 'anchor'):
                    self.anchor.close()
            finally:
                os.close(self.lock)
            raise RuntimeError(f'{phase}: {exc}') from exc

    def close(self):
        try:
            self.anchor.close()
        finally:
            os.close(self.lock)

    def sizes(self):
        result = []
        for suffix in ('', '-wal', '-shm'):
            try:
                result.append(Path(str(self.path) + suffix).stat().st_size)
            except FileNotFoundError:
                result.append(0)
        return result

    def check_sizes(self):
        if any(actual > limit for actual, limit in zip(self.sizes(), (MAIN_BYTES, WAL_BYTES, SHM_BYTES))):
            raise ValueError('SQLite file exceeds configured byte budget')

    def connect(self, create=False, readonly=False):
        mode = 'ro' if readonly else 'rwc' if create else 'rw'
        db = sqlite3.connect(self.path.resolve().as_uri() + '?mode=' + mode,
                             uri=True, timeout=0.15, isolation_level=None)
        try:
            db.execute('PRAGMA synchronous=FULL')
            db.execute('PRAGMA cache_size=-512')
            db.execute('PRAGMA cache_spill=OFF')
            db.execute('PRAGMA temp_store=MEMORY')
            db.execute('PRAGMA mmap_size=0')
            db.execute('PRAGMA wal_autocheckpoint=0')
            if db.execute(f'PRAGMA max_page_count={PAGES}').fetchone() != (PAGES,):
                raise ValueError('cannot enforce SQLite page cap')
        except BaseException:
            db.close()
            raise
        return db

    @staticmethod
    def enable_wal(db, initialize=False):
        sql = 'PRAGMA journal_mode=WAL' if initialize else 'PRAGMA journal_mode'
        if db.execute(sql).fetchone() != ('wal',) or db.execute('PRAGMA synchronous').fetchone() != (2,):
            raise ValueError('WAL/FULL required')

    def migrate(self, db):
        """Upgrade a version 1 graph to version 2 in one durable transaction."""
        db.execute('BEGIN IMMEDIATE')
        try:
            if db.execute('PRAGMA user_version').fetchone() != (1,):
                raise ValueError('unexpected graph format for migration')
            db.execute('ALTER TABLE state RENAME TO state_v1')
            db.execute(SCHEMA['state'])
            db.execute('INSERT INTO state SELECT id,version,identities,intervals,0 FROM state_v1')
            db.execute('DROP TABLE state_v1')
            db.execute(SCHEMA['handoffs'])
            db.execute(SCHEMA['handoff_edges'])
            db.execute(SCHEMA['handoff_pending'])
            db.execute('PRAGMA user_version=2')
            db.commit()
        except BaseException:
            db.rollback()
            raise
        self.check_sizes()

    def reconcile_handoffs(self, db):
        """Resolve a handoff whose durable publish outlived its state marker."""
        pending = db.execute("SELECT id,base FROM handoffs WHERE state='pending'").fetchone()
        if pending is None:
            return
        handoff_id, base = pending
        rows = db.execute('SELECT src,label,dst,desired FROM handoff_edges WHERE handoff=? ORDER BY position',
                          (handoff_id,)).fetchall()
        published = True
        for src, label, dst, desired in rows:
            head = db.execute('SELECT last,live FROM heads WHERE src=? AND label=? AND dst=?',
                              (src, label, dst)).fetchone()
            if head is None or head[0] <= base or head[1] != desired:
                published = False
                break
        if published:
            version = db.execute('SELECT version FROM state').fetchone()[0]
            db.execute('BEGIN IMMEDIATE')
            cursor = db.execute("UPDATE handoffs SET state='committed',finished=? WHERE id=? AND state='pending'",
                                (version, handoff_id))
            if cursor.rowcount != 1:
                raise ValueError('handoff reconciliation update failed')
            self.persist(db, time.monotonic() + 60, 'after_handoff_reconcile')
            self.hook('after_handoff_reconcile')

    def validate(self, db, *, migrate=True):
        self.enable_wal(db)
        if db.execute('PRAGMA page_size').fetchone() != (PAGE,):
            raise ValueError('page size mismatch')
        integrity = db.execute('PRAGMA integrity_check').fetchone()
        if integrity != ('ok',):
            raise ValueError(f'SQLite integrity check: {integrity}')
        schema = dict(db.execute('SELECT name,sql FROM sqlite_schema'))
        format_version = db.execute('PRAGMA user_version').fetchone()[0]
        if not migrate and format_version == 1:
            if schema != SCHEMA_V1:
                raise ValueError('graph format mismatch')
        elif format_version == 2 and schema == SCHEMA:
            pass
        else:
            raise ValueError('graph format mismatch')
        row = db.execute('SELECT version,identities,intervals FROM state WHERE id=1').fetchone()
        if row is None:
            raise ValueError('missing graph state')
        version, identities, intervals = row
        if (identities > IDENTITIES or intervals > INTERVALS or
                identities != db.execute('SELECT count(*) FROM heads').fetchone()[0] or
                intervals != db.execute('SELECT count(*) FROM forward').fetchone()[0]):
            raise ValueError('graph counts mismatch')
        for left, right in (('forward', 'reverse'), ('reverse', 'forward')):
            if db.execute(f'''SELECT 1 FROM {left} l WHERE NOT EXISTS (
                SELECT 1 FROM {right} r WHERE r.src=l.src AND r.dst=l.dst AND r.label=l.label
                AND r.born=l.born AND r.end IS l.end) LIMIT 1''').fetchone():
                raise ValueError('graph mirror mismatch')
        if db.execute('''SELECT 1 FROM forward f LEFT JOIN heads h USING(src,label,dst)
                        WHERE h.last IS NULL OR f.born>h.last OR f.end>h.last LIMIT 1''').fetchone():
            raise ValueError('interval disagrees with write head')
        if db.execute('''SELECT 1 FROM heads h WHERE last>? OR live != EXISTS (
            SELECT 1 FROM forward f WHERE f.src=h.src AND f.dst=h.dst AND f.label=h.label
            AND f.end IS NULL) LIMIT 1''', (version,)).fetchone():
            raise ValueError('invalid write head')
        if (db.execute('SELECT coalesce(max(last),0) FROM heads').fetchone()[0] != version or
            db.execute('''SELECT 1 FROM (SELECT born,end,lead(born) OVER (
                PARTITION BY src,dst,label ORDER BY born) AS next FROM forward)
                WHERE next IS NOT NULL AND (end IS NULL OR end>next) LIMIT 1''').fetchone()):
            raise ValueError('invalid version or overlapping intervals')
        if format_version == 2:
            if db.execute("SELECT count(*) FROM handoffs WHERE state='pending'").fetchone()[0] > 1:
                raise ValueError('multiple pending handoffs')
            if db.execute('''SELECT 1 FROM handoff_edges he WHERE NOT EXISTS (
                SELECT 1 FROM handoffs h WHERE h.id=he.handoff) LIMIT 1''').fetchone():
                raise ValueError('orphan handoff edits')
            if db.execute('''SELECT 1 FROM handoff_edges GROUP BY handoff
                HAVING count(*)>64 OR min(position)<>0 OR max(position)<>count(*)-1
                OR count(DISTINCT position)<>count(*) LIMIT 1''').fetchone():
                raise ValueError('invalid handoff edit ordering')
            if db.execute('''SELECT 1 FROM handoffs WHERE base>? OR finished<base OR
                (state='pending') <> (finished IS NULL) LIMIT 1''', (version,)).fetchone():
                raise ValueError('invalid handoff record')
            if (db.execute('SELECT handoff_seq FROM state').fetchone()[0]
                    < db.execute('SELECT coalesce(max(id),0) FROM handoffs').fetchone()[0]):
                raise ValueError('handoff sequence mismatch')

    def checkpoint(self, db):
        result = db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        self.check_sizes()
        if result != (0, 0, 0) or self.sizes()[1]:
            raise ValueError(f'WAL checkpoint incomplete: {result}')

    @contextlib.contextmanager
    def access(self, deadline, write=False):
        with self.windows.enter(write, deadline):
            db = None
            try:
                db = self.connect()
                db.set_progress_handler(lambda: time.monotonic() >= deadline, 512)
                remaining(deadline)
                if write:
                    if self.blocked:
                        raise Fault('WRITE_BLOCKED', self.blocked)
                    try:
                        self.checkpoint(db)
                    except (ValueError, sqlite3.Error) as exc:
                        self.blocked = f'checkpoint failed; restart required: {exc}'
                        raise Fault('WRITE_BLOCKED', self.blocked) from exc
                yield db
            except sqlite3.Error as exc:
                code = getattr(exc, 'sqlite_errorcode', 0) & 255
                if code == sqlite3.SQLITE_INTERRUPT:
                    raise Fault('DEADLINE', 'database operation interrupted') from exc
                if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise Fault('DEADLINE', 'database lock unavailable') from exc
                if code == sqlite3.SQLITE_FULL:
                    raise Fault('LIMIT', 'database page budget exhausted') from exc
                raise Fault('STORAGE', 'storage operation failed') from exc
            finally:
                if db is not None:
                    db.close()  # Roll back uncommitted work before unlocking.

    def persist(self, db, deadline, phase='after_commit'):
        remaining(deadline)
        try:
            db.commit()
        except sqlite3.Error as exc:
            # Conservative at the COMMIT boundary, including failures after sync.
            self.blocked = 'commit outcome uncertain; restart required'
            raise Fault('COMMIT_UNKNOWN', self.blocked) from exc
        self.hook(phase)

    def begin(self, write, deadline):
        with self.access(deadline) as db:
            if write and self.blocked:
                raise Fault('WRITE_BLOCKED', self.blocked)
            version = db.execute('SELECT version FROM state').fetchone()[0]
            view = View(version, write, time.monotonic() + self.lifetime)
            with self.guard:
                self.views.add(view)
            return view

    def release(self, view):
        with self.guard:
            self.views.discard(view)
            view.edits.clear()

    def prune(self, now):
        # Called with guard held. Busy requests keep their pin through completion.
        for view in tuple(self.views):
            if not view.busy and view.expires <= now:
                self.views.remove(view)
                view.edits.clear()

    @contextlib.contextmanager
    def use(self, view):
        if view is None:
            raise Fault('TX_STATE', 'transaction required')
        with self.guard:
            self.prune(time.monotonic())
            if view not in self.views:
                raise Fault('EXPIRED', 'transaction expired')
            view.busy = True
        try:
            yield
        finally:
            with self.guard:
                view.busy = False
                self.prune(time.monotonic())

    def publish_edits(self, db, base, edits, deadline, *, forward_hook='commit_forward',
                      commit_hook='after_commit'):
        """Apply one non-empty edit batch inside an already open write transaction."""
        version, identities, intervals = db.execute('SELECT version,identities,intervals FROM state').fetchone()
        changes = []
        for edge, desired in edits:
            head = db.execute('SELECT last,live FROM heads WHERE src=? AND label=? AND dst=?', edge).fetchone()
            if head and head[0] > base:
                raise Fault('WRITE_CONFLICT', 'edge written since transaction began')
            live = bool(head and head[1])
            identities += int(head is None)
            intervals += int(desired and not live)
            changes.append((edge, live, desired))
        if identities > IDENTITIES or intervals > INTERVALS or version == 2**63 - 1:
            raise Fault('LIMIT', 'graph capacity exhausted')
        version += 1
        for table in ORDERS:
            for edge, live, desired in changes:
                if desired and not live:
                    db.execute(f'INSERT INTO {table}(src,label,dst,born) VALUES(?,?,?,?)', (*edge, version))
                elif live and not desired:
                    cursor = db.execute(f'UPDATE {table} SET end=? WHERE src=? AND label=? AND dst=? AND end IS NULL', (version, *edge))
                    if cursor.rowcount != 1:
                        raise Fault('STORAGE', 'missing live interval')
            if table == 'forward':
                self.hook(forward_hook)
        db.executemany('INSERT INTO heads VALUES(?,?,?,?,?) ON CONFLICT(src,label,dst) DO UPDATE SET last=excluded.last,live=excluded.live',
                       ((*edge, version, desired) for edge, _, desired in changes))
        db.execute('UPDATE state SET version=?,identities=?,intervals=?', (version, identities, intervals))
        self.persist(db, deadline, commit_hook)
        return {'version': version, 'changed': True}

    def commit(self, view, deadline):
        if not view.edits:
            return {'version': view.version, 'changed': False}
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            pending = db.execute("SELECT id FROM handoffs WHERE state='pending'").fetchone()
            if pending:
                marks = ','.join('(?,?,?)' for _ in view.edits)
                params = [value for edge in view.edits for value in edge]
                overlap = db.execute(
                    f'SELECT 1 FROM handoff_edges WHERE handoff=? AND (src,label,dst) IN ({marks}) LIMIT 1',
                    (pending[0], *params)).fetchone()
                if overlap:
                    raise Fault('WRITE_CONFLICT', 'batch overlaps the pending handoff')
            return self.publish_edits(db, view.version, sorted(view.edits.items()), deadline)

    def handoff_create(self, view, deadline):
        if not view.edits:
            raise Fault('BAD_INPUT', 'handoff requires a non-empty write transaction')
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute("SELECT 1 FROM handoffs WHERE state='pending'").fetchone():
                raise Fault('LIMIT', 'a pending handoff already exists')
            try:
                seq = db.execute('SELECT handoff_seq FROM state').fetchone()[0] + 1
                edits = sorted(view.edits.items())
                db.execute('INSERT INTO handoffs(id,base,state,finished) VALUES(?,?,?,?)',
                           (seq, view.version, 'pending', None))
                db.executemany('INSERT INTO handoff_edges(handoff,position,src,label,dst,desired) VALUES(?,?,?,?,?,?)',
                               ((seq, position, *edge, int(desired))
                                for position, (edge, desired) in enumerate(edits)))
                db.execute('UPDATE state SET handoff_seq=?', (seq,))
                self.persist(db, deadline)
            except sqlite3.IntegrityError as exc:
                raise Fault('LIMIT', 'handoff slot or storage budget exhausted') from exc
            return {'id': seq, 'version': view.version,
                    'edits': [dict(src=edge[0], label=edge[1], dst=edge[2],
                                   op='add' if desired else 'remove')
                              for edge, desired in edits]}

    def handoff_fetch(self, handoff_id, deadline):
        with self.access(deadline) as db:
            row = db.execute('SELECT id,base,state FROM handoffs WHERE id=?', (handoff_id,)).fetchone()
            if row is None or row[2] != 'pending':
                raise Fault('NOT_FOUND', 'unknown or finished handoff identifier')
            edges = db.execute('SELECT src,label,dst,desired FROM handoff_edges WHERE handoff=? ORDER BY position',
                               (handoff_id,)).fetchall()
            return {'id': row[0], 'version': row[1], 'state': row[2],
                    'edits': [dict(src=src, label=label, dst=dst, op='add' if desired else 'remove')
                              for src, label, dst, desired in edges]}

    def handoff_commit(self, handoff_id, deadline):
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT base,state FROM handoffs WHERE id=?', (handoff_id,)).fetchone()
            if row is None or row[1] != 'pending':
                raise Fault('NOT_FOUND', 'unknown or finished handoff identifier')
            base, _ = row
            rows = db.execute('SELECT src,label,dst,desired FROM handoff_edges WHERE handoff=? ORDER BY position',
                              (handoff_id,)).fetchall()
            edits = [((src, label, dst), bool(desired)) for src, label, dst, desired in rows]
            result = self.publish_edits(db, base, edits, deadline,
                                        forward_hook='handoff_forward', commit_hook='handoff_committed')
            cursor = db.execute("UPDATE handoffs SET state='committed',finished=? WHERE id=? AND state='pending'",
                                (result['version'], handoff_id))
            if cursor.rowcount != 1:
                raise Fault('STORAGE', 'handoff state update failed')
            try:
                self.persist(db, deadline, 'after_handoff_finish')
            except Fault:
                # The graph publish is durable; only restart reconciliation can finish the marker.
                self.blocked = 'handoff marker uncertain; restart required'
                raise
            result['id'] = handoff_id
            return result

    def handoff_cancel(self, handoff_id, deadline):
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT base,state FROM handoffs WHERE id=?', (handoff_id,)).fetchone()
            if row is None or row[1] != 'pending':
                raise Fault('NOT_FOUND', 'unknown or finished handoff identifier')
            base, _ = row
            cursor = db.execute("UPDATE handoffs SET state='canceled',finished=? WHERE id=? AND state='pending'",
                                (base, handoff_id))
            if cursor.rowcount != 1:
                raise Fault('STORAGE', 'handoff state update failed')
            self.persist(db, deadline)
            return {}

    def collect(self, deadline):
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            version = db.execute('SELECT version FROM state').fetchone()[0]
            with self.guard:
                self.prune(time.monotonic())
                floor = min((view.version for view in self.views), default=version)
            rows = db.execute('SELECT src,label,dst,born,end FROM forward INDEXED BY ended WHERE end<=? ORDER BY end,src,dst,label,born LIMIT 128', (floor,)).fetchall()
            counts = {}
            for table in ORDERS:
                counts[table] = db.executemany(f'DELETE FROM {table} WHERE src=? AND label=? AND dst=? AND born=? AND end=?', rows).rowcount
                if counts[table] != len(rows):
                    raise Fault('STORAGE', 'interval missing during collection')
                if rows and table == 'forward':
                    self.hook('collect_forward')
            if rows:
                db.execute('UPDATE state SET intervals=intervals-?', (len(rows),))
                self.persist(db, deadline)
            return dict(count=len(rows), floor=floor, **counts)

    def status(self, deadline):
        with self.access(deadline) as db:
            version, identities, intervals = db.execute('SELECT version,identities,intervals FROM state').fetchone()
            pending = db.execute("SELECT count(*) FROM handoffs WHERE state='pending'").fetchone()[0]
            with self.guard:
                self.prune(time.monotonic())
                active = len(self.views)
            main, wal, shm = self.sizes()
            return dict(version=version, active_views=active, identities=identities, intervals=intervals,
                        handoffs_pending=pending, database_bytes=main, wal_bytes=wal, shm_bytes=shm,
                        write_blocked=self.blocked)

    def query(self, view, args, deadline):
        start, direction, labels, hops, target = args
        outgoing = direction == 'out'
        table, field, adjacent = ('forward', 'src', 2) if outgoing else ('reverse', 'dst', 0)
        origin = 0 if outgoing else 2
        overlay = {}
        for edge, desired in view.edits.items():
            overlay.setdefault(edge[origin], {})[edge] = desired
        budget = 8192
        with self.access(deadline) as db:
            db.execute('BEGIN')

            def neighbors(node):
                nonlocal budget
                remaining(deadline)
                edits = overlay.get(node, {})
                visible = {edge for edge, desired in edits.items() if desired and (labels is None or edge[1] in labels)}
                for src, label, dst, born, end in db.execute(f'SELECT src,label,dst,born,end FROM {table} WHERE {field}=?', (node,)):
                    budget -= 1
                    if budget < 0:
                        raise Fault('LIMIT', 'index candidate budget exceeded')
                    edge = src, label, dst
                    if (born <= view.version and (end is None or view.version < end) and
                            edge not in edits and (labels is None or label in labels)):
                        visible.add(edge)
                return sorted(visible, key=lambda edge: (edge[adjacent], edge[1]))

            if hops is None:
                edges = neighbors(start)
                if len(edges) > 256:
                    raise Fault('LIMIT', 'neighbor result budget exceeded')
                return edges
            queue = deque([((start,), ())])
            result = []
            generated = 0
            while queue:
                nodes, edges = queue.popleft()
                for edge in neighbors(nodes[-1]):
                    next_node = edge[adjacent]
                    if next_node in nodes:
                        continue
                    generated += 1
                    if generated > 4096:
                        raise Fault('LIMIT', 'path state budget exceeded')
                    path_nodes, path_edges = (*nodes, next_node), (*edges, edge)
                    if target is None or next_node == target:
                        if len(result) == 128:
                            raise Fault('LIMIT', 'path result budget exceeded')
                        result.append(dict(nodes=path_nodes, edges=path_edges))
                    # A simple path can never return to its terminal node.
                    if len(path_edges) < hops and next_node != target:
                        queue.append((path_nodes, path_edges))
            return result
