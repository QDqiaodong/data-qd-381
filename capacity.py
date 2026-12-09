"""Durably coordinate paired allocations across separate SQLite capacity pools."""
from contextlib import closing, contextmanager
from pathlib import Path
import fcntl
import json
import re
import secrets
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


def new_voucher():
    # Unpredictable capability token; the bench database is the authority that
    # recognizes it, so a forged or altered string simply misses the ledger.
    return 'vch-' + secrets.token_urlsafe(24)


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

    # ------------------------------------------------------------------
    # Bench handoff vouchers
    #
    # A cancellation leaves the original bench allocation row in place so the
    # batch keeps counting against capacity; a voucher row in this same
    # database is the standalone handover receipt.  `start_bench` needs only
    # the bench database, so the duty officer can release the benches even
    # when the coordinator and the archival pool are unreachable.
    # ------------------------------------------------------------------

    @staticmethod
    def _create_voucher_table(conn):
        conn.execute(
            'CREATE TABLE IF NOT EXISTS voucher ('
            'token TEXT PRIMARY KEY, origin TEXT NOT NULL, units INTEGER NOT NULL, '
            "state TEXT NOT NULL, recipient TEXT)")

    def issue_voucher(self, origin, token, units):
        """Durably record the bench batch backing a cancellation voucher."""
        check_id(origin)
        if not isinstance(token, str) or not token:
            raise AllocationError('invalid voucher')
        check_units(units)
        with writing(self.path) as conn:
            self._create_voucher_table(conn)
            conn.execute(
                "INSERT OR IGNORE INTO voucher(token,origin,units,state,recipient) "
                "VALUES (?,?,?,'issued',NULL)",
                (token, origin, units))

    def committed_units(self, identity):
        with closing(connect(self.path)) as conn:
            row = conn.execute(
                "SELECT units FROM allocation WHERE id=? AND state='committed'",
                (identity,)).fetchone()
        return None if row is None else row[0]

    def voucher_recipient(self, identity):
        """The experiment that consumed a used voucher, or None."""
        with closing(connect(self.path)) as conn:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='voucher'"
            ).fetchone()
            if exists is None:
                return None
            row = conn.execute(
                "SELECT recipient FROM voucher WHERE recipient=? AND state='used' LIMIT 1",
                (identity,)).fetchone()
        return None if row is None else row[0]

    def start_bench(self, identity, voucher):
        """Hand the whole cancelled bench batch to a new experiment.

        Returns ``'started'``.  Every rejection raises AllocationError and
        leaves all occupancy unchanged.  Replaying the same experiment with
        the exact same voucher is idempotent.
        """
        check_id(identity)
        if not isinstance(voucher, str) or not voucher:
            raise AllocationError('invalid voucher')
        with writing(self.path) as conn:
            self._create_voucher_table(conn)
            slip = conn.execute(
                'SELECT origin,units,state,recipient FROM voucher WHERE token=?',
                (voucher,)).fetchone()
            if slip is None:
                raise AllocationError('unknown or forged bench voucher')
            _origin, _units, state, recipient = slip
            if state == 'used':
                if recipient == identity:
                    return 'started'
                raise AllocationError('voucher was already used by another experiment')
            if state != 'issued':
                raise AllocationError('voucher cancellation is not confirmed')
            # A fresh experiment must not hijack an identity already entered
            # as an ordinary (reserve-created) pool allocation.
            if conn.execute('SELECT 1 FROM allocation WHERE id=?', (identity,)).fetchone():
                raise AllocationError('identity is already registered in this pool')
            # The same experiment may not present a second voucher.
            if conn.execute(
                    "SELECT 1 FROM voucher WHERE recipient=? AND state='used'",
                    (identity,)).fetchone():
                raise AllocationError('experiment already used a different voucher')
            claimed = conn.execute(
                "UPDATE voucher SET state='used', recipient=? "
                "WHERE token=? AND state='issued'",
                (identity, voucher)).rowcount
            if claimed != 1:
                raise AllocationError('voucher claim was not atomic')
            # The origin allocation row stays committed and keeps the batch
            # occupied; the voucher now binds those units to ``identity``.
            return 'started'

    def release(self, identity, units):
        """Return one named allocation's units to ordinary pool capacity.

        Targeted and idempotent: only the row for ``identity`` is touched, so
        repeated recovery can never give back a later allocation.  A missing
        or already released row is a no-op returning False.
        """
        check_id(identity)
        check_units(units)
        with writing(self.path) as conn:
            prior = conn.execute(
                'SELECT units,state FROM allocation WHERE id=?', (identity,)).fetchone()
            if prior is None:
                return False
            old_units, state = prior
            if old_units != units:
                raise AllocationError('release does not match recorded allocation')
            if state == 'aborted':
                return False
            if state not in ('prepared', 'committed'):
                raise AllocationError('allocation cannot be released from state %r' % state)
            conn.execute("UPDATE allocation SET state='aborted' WHERE id=?", (identity,))
            return True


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
            conn.execute('CREATE TABLE IF NOT EXISTS cancellation (id TEXT PRIMARY KEY, voucher TEXT NOT NULL UNIQUE, plan TEXT NOT NULL, storage_released INTEGER NOT NULL DEFAULT 0)')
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
        # An experiment already released through a bench voucher owns the
        # bench batch and can never become an ordinary paired allocation,
        # even if it asks for the same bench quantity.
        if self.pools['bench'].voucher_recipient(identity) is not None:
            raise AllocationError('identity already started from a bench voucher')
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

    def cancel(self, identity):
        """Revoke a fully committed two-pool allocation.

        On success returns the stable, non-empty bench handover voucher.  The
        cancellation decision and the bench voucher are persisted before the
        slip is returned; the archival (``storage``) release is recorded as
        pending and completed by :meth:`recover`, so this call never needs
        the storage database to be writable.  Repeating the call for the same
        identity returns the identical voucher.
        """
        check_id(identity)
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                decision = conn.execute(
                    'SELECT plan,state,done FROM decision WHERE id=?', (identity,)).fetchone()
                recorded = conn.execute(
                    'SELECT voucher,plan FROM cancellation WHERE id=?', (identity,)).fetchone()

            if recorded is not None:
                token, encoded = recorded
                plan = json.loads(encoded)
                # Reconcile the bench slip in case the process died between
                # the coordinator commit and the bench voucher write.
                self.pools['bench'].issue_voucher(identity, token, plan['bench'])
                return token

            if decision is None:
                raise AllocationError('unknown allocation identity')
            encoded, state, done = decision
            if state != 'committed' or done != 1:
                raise AllocationError('only a fully committed allocation can be cancelled')
            plan = json.loads(encoded)
            if set(plan) != set(self.pools):
                raise AllocationError('stored allocation plan does not match the pools')
            for units in plan.values():
                check_units(units)
            # The coordinator marks done only after both pool commits succeed,
            # so done=1 is the durable proof that storage holds its units.
            # Verify the bench half directly because the voucher lives there.
            if self.pools['bench'].committed_units(identity) != plan['bench']:
                raise AllocationError('bench allocation is not fully committed')

            token = new_voucher()
            with writing(self.path) as conn:
                conn.execute(
                    'INSERT INTO cancellation(id,voucher,plan,storage_released) '
                    'VALUES (?,?,?,0)',
                    (identity, token, encoded))
            # Bench is writable on the cancel path; its voucher row is the
            # standalone receipt consumed by Pool.start_bench.
            self.pools['bench'].issue_voucher(identity, token, plan['bench'])
            return token

    def _recover_cancellations(self):
        with closing(connect(self.path)) as conn:
            pending = conn.execute(
                'SELECT id,plan FROM cancellation WHERE storage_released=0 ORDER BY id'
            ).fetchall()
        for identity, encoded in pending:
            plan = json.loads(encoded)
            # Targeted release of exactly this original storage batch; the
            # call is idempotent and never touches later allocations.
            self.pools['storage'].release(identity, plan['storage'])
            with writing(self.path) as conn:
                conn.execute(
                    'UPDATE cancellation SET storage_released=1 '
                    'WHERE id=? AND storage_released=0',
                    (identity,))

    def recover(self):
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                queued = conn.execute('SELECT id,plan,state,done FROM decision WHERE done=0 ORDER BY id').fetchall()
            result = {identity: self._resume(identity, json.loads(plan), state, done)
                    for identity, plan, state, done in queued}
            self._recover_cancellations()
            return result
