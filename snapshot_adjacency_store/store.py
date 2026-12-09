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
SCHEMA = {
    'state': "CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version>=0), identities INTEGER NOT NULL CHECK(identities>=0), intervals INTEGER NOT NULL CHECK(intervals>=0)) STRICT",
    'heads': f"CREATE TABLE heads(src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,last INTEGER NOT NULL CHECK(last>0),live INTEGER NOT NULL CHECK(live IN (0,1)),PRIMARY KEY(src,label,dst),{EDGE_CHECK}) STRICT, WITHOUT ROWID",
}
for table, order in ORDERS.items():
    SCHEMA[table] = f"""CREATE TABLE {table}(src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,
    born INTEGER NOT NULL CHECK(born>0),end INTEGER CHECK(end>born),PRIMARY KEY({order},born),{EDGE_CHECK}) STRICT, WITHOUT ROWID"""
SCHEMA['ended'] = 'CREATE INDEX ended ON forward(end,src,dst,label,born) WHERE end IS NOT NULL'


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


@dataclass(eq=False)
class Reconciliation:
    """Connection-scoped record of up to two committed paths-query time points."""
    expires: float
    args: tuple = None
    points: list = field(default_factory=list)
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
        self.reconciliations = set()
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
                    self.validate(inspection)
            self.anchor = self.connect(create=fresh)
            if fresh:
                self.anchor.execute(f'PRAGMA page_size={PAGE}')
                self.enable_wal(self.anchor, initialize=True)
                self.anchor.execute('BEGIN IMMEDIATE')
                for sql in SCHEMA.values():
                    self.anchor.execute(sql)
                self.anchor.execute('PRAGMA user_version=1')
                self.anchor.execute('INSERT INTO state VALUES(1,0,0,0)')
                self.anchor.commit()
                self.validate(self.anchor)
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

    def validate(self, db):
        self.enable_wal(db)
        if db.execute('PRAGMA page_size').fetchone() != (PAGE,):
            raise ValueError('page size mismatch')
        integrity = db.execute('PRAGMA integrity_check').fetchone()
        if integrity != ('ok',):
            raise ValueError(f'SQLite integrity check: {integrity}')
        schema = dict(db.execute('SELECT name,sql FROM sqlite_schema'))
        if schema != SCHEMA or db.execute('PRAGMA user_version').fetchone() != (1,):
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

    def persist(self, db, deadline):
        remaining(deadline)
        try:
            db.commit()
        except sqlite3.Error as exc:
            # Conservative at the COMMIT boundary, including failures after sync.
            self.blocked = 'commit outcome uncertain; restart required'
            raise Fault('COMMIT_UNKNOWN', self.blocked) from exc
        self.hook('after_commit')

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

    def open_reconciliation(self):
        record = Reconciliation(time.monotonic() + self.lifetime)
        with self.guard:
            self.reconciliations.add(record)
        return record

    def close_reconciliation(self, record):
        with self.guard:
            self.reconciliations.discard(record)
            record.points.clear()

    def prune(self, now):
        # Called with guard held. Busy requests keep their pin through completion.
        for view in tuple(self.views):
            if not view.busy and view.expires <= now:
                self.views.remove(view)
                view.edits.clear()
        for record in tuple(self.reconciliations):
            if not record.busy and record.expires <= now:
                self.reconciliations.remove(record)
                record.points.clear()

    def pin_floor(self, now):
        # Called with guard held. Reconciliation time points pin history like views.
        floor_values = [view.version for view in self.views]
        floor_values.extend(point for record in self.reconciliations for point in record.points)
        return min(floor_values, default=None)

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

    @contextlib.contextmanager
    def use_reconciliation(self, record):
        if record is None:
            raise Fault('TX_STATE', 'reconciliation required')
        with self.guard:
            self.prune(time.monotonic())
            if record not in self.reconciliations:
                raise Fault('EXPIRED', 'reconciliation expired')
            record.busy = True
        try:
            yield
        finally:
            with self.guard:
                record.busy = False
                self.prune(time.monotonic())

    def commit(self, view, deadline):
        if not view.edits:
            return {'version': view.version, 'changed': False}
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            version, identities, intervals = db.execute('SELECT version,identities,intervals FROM state').fetchone()
            changes = []
            for edge, desired in view.edits.items():
                head = db.execute('SELECT last,live FROM heads WHERE src=? AND label=? AND dst=?', edge).fetchone()
                if head and head[0] > view.version:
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
                    self.hook('commit_forward')
            db.executemany('INSERT INTO heads VALUES(?,?,?,?,?) ON CONFLICT(src,label,dst) DO UPDATE SET last=excluded.last,live=excluded.live',
                           ((*edge, version, desired) for edge, _, desired in changes))
            db.execute('UPDATE state SET version=?,identities=?,intervals=?', (version, identities, intervals))
            self.persist(db, deadline)
            return {'version': version, 'changed': True}

    def collect(self, deadline):
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            version = db.execute('SELECT version FROM state').fetchone()[0]
            with self.guard:
                self.prune(time.monotonic())
                floor = self.pin_floor(time.monotonic())
                if floor is None:
                    floor = version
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
            with self.guard:
                self.prune(time.monotonic())
                active = len(self.views)
            main, wal, shm = self.sizes()
            return dict(version=version, active_views=active, identities=identities, intervals=intervals,
                        database_bytes=main, wal_bytes=wal, shm_bytes=shm, write_blocked=self.blocked)

    def query(self, view, args, deadline):
        start, direction, labels, hops, target = args
        outgoing = direction == 'out'
        origin = 0 if outgoing else 2
        overlay = {}
        for edge, desired in view.edits.items():
            overlay.setdefault(edge[origin], {})[edge] = desired
        if hops is None:
            return self._neighbors(view, args, overlay, deadline)
        return self._paths(view.version, args, overlay, deadline)

    def _neighbors(self, view, args, overlay, deadline):
        start, direction, labels, hops, target = args
        budget = 8192
        with self.access(deadline) as db:
            db.execute('BEGIN')
            edges = self._neighbor_rows(db, view, args, overlay, start, deadline, budget)[0]
            if len(edges) > 256:
                raise Fault('LIMIT', 'neighbor result budget exceeded')
            return edges

    def _neighbor_rows(self, db, view, args, overlay, node, deadline, budget):
        start, direction, labels, hops, target = args
        outgoing = direction == 'out'
        table, field, adjacent = ('forward', 'src', 2) if outgoing else ('reverse', 'dst', 0)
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
        return sorted(visible, key=lambda edge: (edge[adjacent], edge[1])), budget

    def _paths(self, version, args, overlay, deadline, db=None):
        """Paths over committed (or overlay-adjusted) state pinned to one version."""
        start, direction, labels, hops, target = args
        pinned = View(version, False, 0.0)
        budget = 8192
        own_window = db is None
        if own_window:
            context = self.access(deadline)
        else:
            context = contextlib.nullcontext(db)
        with context as connection:
            if own_window:
                connection.execute('BEGIN')
            queue = deque([((start,), ())])
            result = []
            generated = 0
            while queue:
                nodes, edges = queue.popleft()
                neighbors, budget = self._neighbor_rows(connection, pinned, args, overlay, nodes[-1], deadline, budget)
                for edge in neighbors:
                    next_node = edge[2 if direction == 'out' else 0]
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

    @staticmethod
    def _path_key(path):
        return tuple(path['nodes']), tuple(tuple(edge) for edge in path['edges'])

    def reconcile_register(self, record, args, deadline):
        with self.use_reconciliation(record):
            if len(record.points) >= 2:
                raise Fault('LIMIT', 'reconciliation holds at most two time points')
            if record.args is not None and record.args != args:
                raise Fault('BAD_INPUT', 'reconciliation query parameters must match the first registration')
            # Pin the committed version and validate every paths budget against
            # that same snapshot inside one physical read window.
            with self.access(deadline) as db:
                db.execute('BEGIN')
                version = db.execute('SELECT version FROM state').fetchone()[0]
                self._paths(version, args, {}, deadline, db=db)
            if record.args is None:
                record.args = args
            record.points.append(version)
            record.expires = time.monotonic() + self.lifetime
            return {'point': len(record.points), 'version': version}

    def reconcile_diff(self, record, deadline):
        with self.use_reconciliation(record):
            if len(record.points) < 2:
                raise Fault('TX_STATE', 'two time points are required before reading the diff')
            first_version, second_version = record.points
            args = record.args
            earlier = self._paths(first_version, args, {}, deadline)
            later = self._paths(second_version, args, {}, deadline)
            old = {self._path_key(path) for path in earlier}
            new = {self._path_key(path) for path in later}
            # Lists keep the paths ordering; identity comparison uses the full path key.
            added = [path for path in later if self._path_key(path) not in old]
            removed = [path for path in earlier if self._path_key(path) not in new]
            return {'versions': [first_version, second_version],
                    'added': added, 'removed': removed}

    def reconcile_end(self, record):
        with self.use_reconciliation(record):
            self.close_reconciliation(record)
