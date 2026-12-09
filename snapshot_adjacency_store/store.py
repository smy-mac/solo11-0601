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
SCHEMA_VERSION = 2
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
    # Displaced identity lineage: when an explicit reuse commit transfers a
    # deleted edge's slot to a new identity, the old head moves here with its
    # latest write version. Old transactions keep detecting conflicts on the
    # displaced identity, and historical intervals stay queryable by pins.
    'retired': f"CREATE TABLE retired(src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,last INTEGER NOT NULL CHECK(last>0),PRIMARY KEY(src,label,dst),{EDGE_CHECK}) STRICT, WITHOUT ROWID",
}
for table, order in ORDERS.items():
    SCHEMA[table] = f"""CREATE TABLE {table}(src INTEGER NOT NULL,label TEXT NOT NULL,dst INTEGER NOT NULL,
    born INTEGER NOT NULL CHECK(born>0),end INTEGER CHECK(end>born),PRIMARY KEY({order},born),{EDGE_CHECK}) STRICT, WITHOUT ROWID"""
SCHEMA['ended'] = 'CREATE INDEX ended ON forward(end,src,dst,label,born) WHERE end IS NOT NULL'
# The verified V2 baseline format (user_version=1, no retired lineage table).
SCHEMA_V1 = {name: sql for name, sql in SCHEMA.items() if name != 'retired'}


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
            self.anchor = None
            if fresh:
                phase = 'initialize graph format'
                self.anchor = self.connect(create=True)
                self.anchor.execute(f'PRAGMA page_size={PAGE}')
                self.enable_wal(self.anchor, initialize=True)
                self.anchor.execute('BEGIN IMMEDIATE')
                for sql in SCHEMA.values():
                    self.anchor.execute(sql)
                self.anchor.execute(f'PRAGMA user_version={SCHEMA_VERSION}')
                self.anchor.execute('INSERT INTO state VALUES(1,0,0,0)')
                self.anchor.commit()
                phase = 'SQLite recovery and graph validation'
                self.validate(self.anchor)
            else:
                # Validate the on-disk directory read-only before opening it
                # read-write, so a rejected start never mutates damaged files.
                phase = 'SQLite recovery and graph validation'
                with contextlib.closing(self.connect(readonly=True)) as inspection:
                    self.validate(inspection)
                phase = 'migrate graph format'
                self.anchor = self.connect()
                self.migrate_format(self.anchor)
                phase = 'SQLite recovery and graph validation'
                self.validate(self.anchor)
            phase = 'startup WAL checkpoint'
            self.checkpoint(self.anchor)
        except BaseException as exc:
            try:
                if getattr(self, 'anchor', None) is not None:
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

    def migrate_format(self, db):
        """Open directories written by the v1 baseline directly."""
        user_version = db.execute('PRAGMA user_version').fetchone()[0]
        tables = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_schema WHERE type='table'")}
        if 'retired' in tables:
            if user_version != SCHEMA_VERSION:
                raise ValueError(f'unsupported graph format version {user_version}')
            return
        if user_version != 1 or not {'state', 'heads', 'forward', 'reverse'} <= tables:
            raise ValueError(f'unsupported graph format (user_version={user_version})')
        # Autocommit DDL (connection isolation_level=None); the startup
        # checkpoint below persists and truncates the resulting WAL.
        db.execute(SCHEMA['retired'])
        db.execute(f'PRAGMA user_version={SCHEMA_VERSION}')

    def validate(self, db):
        self.enable_wal(db)
        if db.execute('PRAGMA page_size').fetchone() != (PAGE,):
            raise ValueError('page size mismatch')
        integrity = db.execute('PRAGMA integrity_check').fetchone()
        if integrity != ('ok',):
            raise ValueError(f'SQLite integrity check: {integrity}')
        schema = dict(db.execute('SELECT name,sql FROM sqlite_schema'))
        user_version = db.execute('PRAGMA user_version').fetchone()[0]
        legacy = schema == SCHEMA_V1 and user_version == 1
        current = schema == SCHEMA and user_version == SCHEMA_VERSION
        if not (legacy or current):
            raise ValueError('graph format mismatch')
        row = db.execute('SELECT version,identities,intervals FROM state WHERE id=1').fetchone()
        if row is None:
            raise ValueError('missing graph state')
        version, identities, intervals = row
        if (identities > IDENTITIES or intervals > INTERVALS or
                identities != db.execute('SELECT count(*) FROM heads').fetchone()[0] or
                intervals != db.execute('SELECT count(*) FROM forward').fetchone()[0]):
            raise ValueError('graph counts mismatch')
        if current:
            if db.execute('SELECT 1 FROM retired r JOIN heads h USING(src,label,dst) LIMIT 1').fetchone():
                raise ValueError('retired identity still occupies a head slot')
            if db.execute('''SELECT 1 FROM retired r WHERE r.last>? OR EXISTS (
                SELECT 1 FROM forward f WHERE f.src=r.src AND f.dst=r.dst AND f.label=r.label
                AND f.end IS NULL) LIMIT 1''', (version,)).fetchone():
                raise ValueError('invalid retired lineage')
        for left, right in (('forward', 'reverse'), ('reverse', 'forward')):
            if db.execute(f'''SELECT 1 FROM {left} l WHERE NOT EXISTS (
                SELECT 1 FROM {right} r WHERE r.src=l.src AND r.dst=l.dst AND r.label=l.label
                AND r.born=l.born AND r.end IS l.end) LIMIT 1''').fetchone():
                raise ValueError('graph mirror mismatch')
        if legacy:
            if db.execute('''SELECT 1 FROM forward f LEFT JOIN heads h USING(src,label,dst)
                            WHERE h.last IS NULL OR f.born>h.last OR f.end>h.last LIMIT 1''').fetchone():
                raise ValueError('interval disagrees with write head')
        elif db.execute('''SELECT 1 FROM forward f WHERE NOT EXISTS (
                SELECT 1 FROM heads h WHERE h.src=f.src AND h.dst=f.dst AND h.label=f.label
                  AND h.last>=f.born AND (f.end IS NULL OR h.last>=f.end)
                UNION ALL
                SELECT 1 FROM retired r WHERE r.src=f.src AND r.dst=f.dst AND r.label=f.label
                  AND r.last>=f.born AND (f.end IS NULL OR r.last>=f.end)) LIMIT 1''').fetchone():
            raise ValueError('interval disagrees with identity lineage')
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

    def commit(self, view, deadline, reuse=False):
        if not view.edits:
            return {'version': view.version, 'changed': False}
        with self.access(deadline, write=True) as db:
            db.execute('BEGIN IMMEDIATE')
            version, identities, intervals = db.execute('SELECT version,identities,intervals FROM state').fetchone()
            # Plan every intent against the committed lineage before mutating
            # anything. Conflict detection runs first: a displaced identity kept
            # in `retired` still reports its latest write version, so slot reuse
            # can never hide a write intent registered after this view's base.
            planned = []
            new_heads = 0
            for edge, desired in view.edits.items():
                head = db.execute(
                    'SELECT last,live FROM heads WHERE src=? AND label=? AND dst=?', edge).fetchone()
                if head is None:
                    tomb = db.execute(
                        'SELECT last FROM retired WHERE src=? AND label=? AND dst=?', edge).fetchone()
                    if tomb is not None and tomb[0] > view.version:
                        raise Fault('WRITE_CONFLICT', 'edge lineage written since transaction began')
                    new_heads += 1
                elif head[0] > view.version:
                    raise Fault('WRITE_CONFLICT', 'edge written since transaction began')
                live = bool(head and head[1])
                planned.append((edge, desired, live, head is not None))
            if version == 2**63 - 1:
                raise Fault('LIMIT', 'version space exhausted')
            new_episodes = sum(1 for _, desired, live, _ in planned if desired and not live)
            # Slot accounting. `identities` is the current registry size
            # (heads rows, capped at IDENTITIES). A reuse commit may transfer
            # slots held by committed-deleted heads into `retired`; the transfer
            # count is planned here and every feasibility failure raises before
            # the first write, so a rejected batch is fully atomic.
            free_slots = IDENTITIES - identities
            victims = []
            if reuse:
                retire_count = max(0, new_heads - max(0, free_slots))
                if retire_count:
                    batch_edges = set(view.edits)
                    deleted = db.execute(
                        'SELECT src,label,dst,last FROM heads WHERE live=0 ORDER BY src,label,dst'
                    ).fetchall()
                    candidates = [row for row in deleted
                                  if (row[0], row[1], row[2]) not in batch_edges]
                    if len(candidates) < retire_count:
                        raise Fault('LIMIT', 'no reusable deleted identity slots')
                    victims = candidates[:retire_count]
            elif identities + new_heads > IDENTITIES:
                raise Fault('LIMIT', 'graph identity capacity exhausted')
            if intervals + new_episodes > INTERVALS:
                raise Fault('LIMIT', 'graph interval capacity exhausted')
            new_version = version + 1
            for table in ORDERS:
                for edge, desired, live, _had_head in planned:
                    if desired and not live:
                        db.execute(f'INSERT INTO {table}(src,label,dst,born) VALUES(?,?,?,?)', (*edge, new_version))
                    elif live and not desired:
                        cursor = db.execute(f'UPDATE {table} SET end=? WHERE src=? AND label=? AND dst=? AND end IS NULL', (new_version, *edge))
                        if cursor.rowcount != 1:
                            raise Fault('STORAGE', 'missing live interval')
                if table == 'forward':
                    self.hook('commit_forward')
            # Transfer recycled slots: preserve the displaced lineage first,
            # then remove the old registry rows.
            for src, label, dst, last in victims:
                db.execute('''INSERT INTO retired(src,label,dst,last) VALUES(?,?,?,?)
                    ON CONFLICT(src,label,dst) DO UPDATE SET last=excluded.last''',
                           (src, label, dst, last))
                db.execute('DELETE FROM heads WHERE src=? AND label=? AND dst=?', (src, label, dst))
            for edge, desired, _live, had_head in planned:
                if had_head:
                    db.execute('''INSERT INTO heads VALUES(?,?,?,?,?) ON CONFLICT(src,label,dst)
                        DO UPDATE SET last=excluded.last,live=excluded.live''',
                               (*edge, new_version, int(desired)))
                else:
                    # A returning identity drops its tombstone and takes a
                    # fresh registry slot; phantom removes register live=0
                    # heads exactly like the ordinary commit path.
                    db.execute('DELETE FROM retired WHERE src=? AND label=? AND dst=?', edge)
                    db.execute('INSERT INTO heads VALUES(?,?,?,?,?)',
                               (*edge, new_version, int(desired)))
            new_identities = db.execute('SELECT count(*) FROM heads').fetchone()[0]
            new_intervals = db.execute('SELECT count(*) FROM forward').fetchone()[0]
            if new_identities > IDENTITIES or new_intervals > INTERVALS:
                raise Fault('LIMIT', 'graph capacity exhausted')
            db.execute('UPDATE state SET version=?,identities=?,intervals=?',
                       (new_version, new_identities, new_intervals))
            self.persist(db, deadline)
            return {'version': new_version, 'changed': True}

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
            retired = db.execute('SELECT count(*) FROM retired').fetchone()[0]
            with self.guard:
                self.prune(time.monotonic())
                active = len(self.views)
            main, wal, shm = self.sizes()
            return dict(version=version, active_views=active, identities=identities, intervals=intervals,
                        retired=retired,
                        database_bytes=main, wal_bytes=wal, shm_bytes=shm, write_blocked=self.blocked)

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
