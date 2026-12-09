"""Durably coordinate paired allocations across separate SQLite capacity pools."""
from contextlib import closing, contextmanager
from pathlib import Path
import fcntl
import json
import re
import sqlite3

IDENTITY = re.compile(r'[A-Za-z0-9_-]{1,64}')
MAX_UNITS = 1000000


class AllocationError(ValueError):
    pass


class Exhausted(AllocationError):
    pass


def check_id(name):
    if not isinstance(name, str) or not IDENTITY.fullmatch(name):
        raise AllocationError('invalid identifier')


def check_units(units):
    if type(units) is not int or not 1 <= units <= MAX_UNITS:
        raise AllocationError('invalid allocation size')


def connect(path):
    return sqlite3.connect(path, timeout=5, isolation_level=None)


@contextmanager
def writing(path):
    with closing(connect(path)) as conn, conn:
        conn.execute('PRAGMA synchronous=FULL')
        conn.execute('BEGIN IMMEDIATE')
        yield conn


def wal(path):
    with closing(connect(path)) as conn:
        if conn.execute('PRAGMA journal_mode=WAL').fetchone() != ('wal',):
            raise AllocationError('SQLite WAL unavailable')


class Pool:
    def __init__(self, path):
        self.path = Path(path).resolve()

    @classmethod
    def initialize(cls, path, limit):
        check_units(limit)
        pool = cls(path)
        wal(pool.path)
        with writing(pool.path) as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS config (id INTEGER PRIMARY KEY CHECK(id=1), capacity INTEGER NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS allocation (id TEXT PRIMARY KEY,units INTEGER NOT NULL, state TEXT NOT NULL)')
            conn.execute('INSERT OR IGNORE INTO config VALUES (1,?)', (limit,))
            if conn.execute('SELECT capacity FROM config').fetchone() != (limit,):
                raise AllocationError('different initialized capacity')
        return pool

    def prepare(self, identity, units):
        check_id(identity)
        check_units(units)
        with writing(self.path) as conn:
            prior = conn.execute('SELECT units,state FROM allocation WHERE id=?', (identity,)).fetchone()
            if prior:
                if prior[0] != units or prior[1] == 'aborted':
                    raise AllocationError('conflicting pool reservation')
                return
            limit, = conn.execute('SELECT capacity FROM config').fetchone()
            used, = conn.execute("SELECT coalesce(sum(units),0) FROM allocation WHERE state!='aborted'").fetchone()
            if used + units > limit:
                raise Exhausted('pool cannot fit allocation')
            conn.execute("INSERT INTO allocation VALUES (?,?,'prepared')", (identity, units))

    def finish(self, identity, units, decision):
        check_id(identity)
        check_units(units)
        if decision not in ('aborted', 'committed'):
            raise AllocationError('invalid pool decision')
        with writing(self.path) as conn:
            prior = conn.execute('SELECT units,state FROM allocation WHERE id=?', (identity,)).fetchone()
            if prior is None and decision == 'aborted':
                conn.execute('INSERT INTO allocation VALUES (?,?,?)', (identity, units, decision))
            elif prior is None or prior[0] != units or prior[1] not in ('prepared', decision):
                raise AllocationError('pool cannot apply decision')
            else:
                conn.execute('UPDATE allocation SET state=? WHERE id=?', (decision, identity))

    def held(self):
        with closing(connect(self.path)) as conn:
            return dict(conn.execute("SELECT state,sum(units) FROM allocation WHERE state!='aborted' GROUP BY state"))


class Coordinator:
    def __init__(self, path, pools):
        self.path = Path(path).resolve()
        if len(pools) != 2 or len({self.path, *(pool.path for pool in pools.values())}) != 3:
            raise AllocationError('use separate databases for one coordinator and two pools')
        for key in pools:
            check_id(key)
        self.pools = dict(pools)
        wal(self.path)
        with writing(self.path) as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), pools TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS decision (id TEXT PRIMARY KEY, plan TEXT NOT NULL, state TEXT NOT NULL, done INTEGER NOT NULL)')
            configured = json.dumps({key: str(pool.path) for key, pool in pools.items()}, sort_keys=True)
            conn.execute('INSERT OR IGNORE INTO settings VALUES (1,?)', (configured,))
            if conn.execute('SELECT pools FROM settings').fetchone() != (configured,):
                raise AllocationError('coordinator pool identity changed')

    @contextmanager
    def _exclusive(self):
        with self.path.with_suffix(self.path.suffix + '.lock').open('a+b') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def _decide(self, identity, state):
        with writing(self.path) as conn:
            changed = conn.execute("UPDATE decision SET state=? WHERE id=? AND state='pending'", (state, identity))
            if changed.rowcount != 1:
                raise AllocationError('decision is already fixed')

    def _finish(self, identity, plan, state):
        for name, units in plan.items():
            self.pools[name].finish(identity, units, state)
        with writing(self.path) as conn:
            conn.execute('UPDATE decision SET done=1 WHERE id=?', (identity,))
        return state

    def reserve(self, identity, plan, *, after_decision=None):
        check_id(identity)
        if not isinstance(plan, dict) or plan.keys() != self.pools.keys():
            raise AllocationError('allocation requires both pools')
        for units in plan.values():
            check_units(units)
        plan = dict(sorted(plan.items()))
        encoded = json.dumps(plan)
        with self._exclusive():
            with writing(self.path) as conn:
                prior = conn.execute('SELECT plan,state,done FROM decision WHERE id=?', (identity,)).fetchone()
                if prior is None:
                    conn.execute("INSERT INTO decision VALUES (?,?,'pending',0)", (identity, encoded))
            if prior is not None:
                if prior[0] != encoded:
                    raise AllocationError('identity already used with other quantities')
                return self._resume(identity, plan, prior[1], prior[2])
            try:
                for name, units in plan.items():
                    self.pools[name].prepare(identity, units)
            except Exhausted:
                decision = 'aborted'
            else:
                decision = 'committed'
            self._decide(identity, decision)
            if after_decision is not None:
                after_decision(decision)
            return self._finish(identity, plan, decision)

    def _resume(self, identity, plan, state, done):
        if done:
            return state
        if state == 'pending':
            state = 'aborted'
            self._decide(identity, state)
        return self._finish(identity, plan, state)

    def recover(self):
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                queued = conn.execute('SELECT id,plan,state,done FROM decision WHERE done=0 ORDER BY id').fetchall()
            return {identity: self._resume(identity, json.loads(plan), state, done)
                    for identity, plan, state, done in queued}
