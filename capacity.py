"""Durably coordinate paired allocations across separate SQLite capacity pools."""
import base64
import hashlib
import os
import shutil
import struct
from collections.abc import Mapping
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
import fcntl
import json
import re
import secrets
import sqlite3
import time

IDENTITY = re.compile(r'[A-Za-z0-9_-]{1,64}')
MAX_UNITS = 1000000

# Dual-pool approval holds: at most this many accepted hold ids are kept in
# one coordinator ledger, and a hold deadline is a positive integer Unix
# second no larger than the signed 64-bit maximum.
MAX_HOLDS_PER_LEDGER = 4096
MAX_HOLD_DEADLINE = (1 << 63) - 1

# A sealed cycle prefix ends in '-' so it can only match an identifier's
# beginning; matching is case-sensitive.
SEAL_PREFIX = re.compile(r'[A-Za-z0-9_]{1,32}-')
MAX_SEALED_PREFIXES = 128

# Batch admission bounds and the lexicographic choice ranking sentinels.
BATCH_MAX_CANDIDATES = 12
BATCH_MAX_PLANS = 3
BATCH_SKIP = -1
BATCH_PLAN_NONE = 255

# ---------------------------------------------------------------------------
# Cross-database disaster-recovery backup format (version 1)
#
# Stream layout, all integers big-endian:
#   MAGIC (9 bytes)
#   u32 header length + header JSON (format/version/checkpoint/checksum)
#   u64 body length + body JSON (logical snapshots of the three databases)
#
# The sink only needs ``write(bytes)`` and is never seeked.  The reader only
# needs ``read(n)``; frames make the stream self-delimiting over pipes too.
# ---------------------------------------------------------------------------
BACKUP_MAGIC = b'CCBAK0001'
BACKUP_FORMAT = 'cc-coordinator-cross-db-backup'
BACKUP_VERSION = 1
BACKUP_POOL_KEYS = ('bench', 'storage')
BACKUP_WRITE_CHUNK = 64 * 1024
BACKUP_MAX_HEADER = 1 << 20
BACKUP_MAX_BODY = 256 << 20


class AllocationError(ValueError):
    pass


class Exhausted(AllocationError):
    pass


class RetiredIdentity(AllocationError):
    """A sealed cycle prefix rejects new work under that prefix."""
    pass


def check_id(name):
    if not isinstance(name, str) or not IDENTITY.fullmatch(name):
        raise AllocationError('invalid identifier')


def check_units(units):
    if type(units) is not int or not 1 <= units <= MAX_UNITS:
        raise AllocationError('invalid allocation size')


# ---------------------------------------------------------------------------
# Atomic batch admission helpers
#
# A batch carries 1..12 ordered candidates; each candidate carries 1..3
# ordered, pairwise distinct two-pool plans.  The optimizer maximizes the
# number of experiments that can start inside the capacity available at the
# decision instant, with the spec'd lexicographic tie-breaks (earlier candidate
# first, then the earlier listed plan of that candidate).  The whole chosen
# roster is one durable batch decision: one ``batch`` row plus one ordinary
# ``decision`` row per admitted experiment, so the existing reserve/recover/
# cancel machinery keeps working unchanged for every admitted identity.
# ---------------------------------------------------------------------------

def canonical_plan(plan):
    """Validate a two-pool plan and return its normalized ``{pool: units}``."""
    if not isinstance(plan, dict):
        raise AllocationError('allocation requires a plan object')
    if set(plan.keys()) != set(BACKUP_POOL_KEYS):
        raise AllocationError('allocation requires both pools')
    normalized = {}
    for name in BACKUP_POOL_KEYS:
        units = plan[name]
        check_units(units)
        normalized[name] = units
    return normalized


def validate_batch_candidates(candidates):
    """Validate the ordered batch input and return normalized candidates.

    Returns ``[(identity, [canonical_plan, ...]), ...]`` in input order.
    Raises :class:`AllocationError` for malformed input or a repeated
    experiment identity inside the batch.
    """
    if not isinstance(candidates, (list, tuple)) or not (
            1 <= len(candidates) <= BATCH_MAX_CANDIDATES):
        raise AllocationError(
            f'batch requires a list of 1 to {BATCH_MAX_CANDIDATES} candidates')
    normalized = []
    seen_identities = set()
    for item in candidates:
        if not isinstance(item, (list, tuple)) or len(item) != 2:
            raise AllocationError('each batch candidate must be (identity, plans)')
        identity, plans = item
        check_id(identity)
        if identity in seen_identities:
            raise AllocationError('batch experiment identities must be unique')
        seen_identities.add(identity)
        if not isinstance(plans, (list, tuple)) or not (
                1 <= len(plans) <= BATCH_MAX_PLANS):
            raise AllocationError(
                f'each candidate requires 1 to {BATCH_MAX_PLANS} plans')
        canonical_plans = []
        seen_plan_fingerprints = set()
        for plan in plans:
            canonical = canonical_plan(plan)
            fingerprint = json.dumps(
                canonical, sort_keys=True, separators=(',', ':'))
            if fingerprint in seen_plan_fingerprints:
                raise AllocationError('plans within a candidate must be distinct')
            seen_plan_fingerprints.add(fingerprint)
            canonical_plans.append(canonical)
        normalized.append((identity, canonical_plans))
    return normalized


def encode_batch_input(normalized):
    """Stable canonical encoding of the full ordered batch input."""
    payload = [[identity, plans] for identity, plans in normalized]
    return json.dumps(payload, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'))


def encode_batch_result(chosen):
    """Encode the ordered admitted ``(position, identity, plan)`` roster."""
    payload = [[identity, plan] for _position, identity, plan in chosen]
    return json.dumps(payload, ensure_ascii=False, sort_keys=True,
                      separators=(',', ':'))


def decode_batch_result(result_encoded):
    payload = json.loads(result_encoded)
    return [(identity, dict(plan)) for identity, plan in payload]


def optimize_batch(normalized, available_bench, available_storage):
    """Return the comparator-best choice code for every candidate.

    A code is ``BATCH_SKIP`` or the index of the chosen plan.  The ranking key
    of a complete code vector is ``(-selected_count, membership, plan_rank)``:
    ``membership[i]`` is 0 when candidate i is selected and 1 otherwise (earlier
    candidates win the count tie), and ``plan_rank[i]`` is the chosen plan
    index or a sentinel for a skip (earlier listed plans win once the roster is
    fixed).

    The forward DP keeps, for each consumed ``(bench, storage)`` pair, only the
    best prefix key.  At equal resource usage the kept prefix dominates every
    discarded prefix for any identical suffix (more selected experiments, or
    the same count with a lexicographically better membership/plan prefix), so
    merging is exact.
    """
    candidate_plans = [
        [(plan['bench'], plan['storage']) for plan in plans]
        for _identity, plans in normalized]
    # usage (consumed bench, consumed storage) -> (ranking key, codes)
    dp = {(0, 0): ((0, (), ()), ())}
    for plans in candidate_plans:
        nxt = {}

        def extend(usage, codes):
            count = sum(code != BATCH_SKIP for code in codes)
            membership = tuple(0 if code != BATCH_SKIP else 1 for code in codes)
            plan_rank = tuple(
                code if code != BATCH_SKIP else BATCH_PLAN_NONE for code in codes)
            key = (-count, membership, plan_rank)
            old = nxt.get(usage)
            if old is None or key < old[0]:
                nxt[usage] = (key, codes)

        for (used_bench, used_storage), (_key, codes) in dp.items():
            extend((used_bench, used_storage), codes + (BATCH_SKIP,))
            for plan_index, (plan_bench, plan_storage) in enumerate(plans):
                new_usage = (used_bench + plan_bench,
                             used_storage + plan_storage)
                if (new_usage[0] <= available_bench
                        and new_usage[1] <= available_storage):
                    extend(new_usage, codes + (plan_index,))
        dp = nxt
    _best_key, codes = min(dp.values(), key=lambda entry: entry[0])
    return codes


def check_seal_prefix(prefix):
    if not isinstance(prefix, str) or not SEAL_PREFIX.fullmatch(prefix):
        raise AllocationError('invalid sealed cycle prefix')
    return prefix


def _sealed_prefix(conn, identity):
    """Return the longest sealed prefix matching ``identity``, or None."""
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sealed_prefix'"
    ).fetchone()
    if exists is None:
        return None
    match = None
    for (prefix,) in conn.execute(
            'SELECT prefix FROM sealed_prefix '
            'WHERE substr(?, 1, length(prefix)) = prefix', (identity,)):
        if match is None or len(prefix) > len(match):
            match = prefix
    return match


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
            conn.execute('CREATE TABLE IF NOT EXISTS sealed_prefix (prefix TEXT PRIMARY KEY)')
            conn.execute('INSERT OR IGNORE INTO config VALUES (1,?)', (limit,))
            if conn.execute('SELECT capacity FROM config').fetchone() != (limit,):
                raise AllocationError('different initialized capacity')
        return pool

    def _create_sealed_table(self, conn):
        conn.execute(
            'CREATE TABLE IF NOT EXISTS sealed_prefix (prefix TEXT PRIMARY KEY)')

    def add_sealed_prefixes(self, prefixes):
        """Mirror the coordinator's sealed cycle prefixes into this pool.

        ``start_bench`` must enforce retirement while only this bench
        database is reachable, so the coordinator keeps the mirror current.
        Re-adding an existing prefix is a no-op.
        """
        with writing(self.path) as conn:
            self._create_sealed_table(conn)
            for prefix in prefixes:
                conn.execute(
                    'INSERT OR IGNORE INTO sealed_prefix(prefix) VALUES (?)',
                    (prefix,))

    def forget_failed(self, identities):
        """Delete this pool's failed (aborted) allocation rows.

        Only rows already settled as aborted are removed; successful
        occupancy, vouchers and prepared/committed rows are untouched.
        """
        if not identities:
            return
        with writing(self.path) as conn:
            for identity in identities:
                conn.execute(
                    "DELETE FROM allocation WHERE id=? AND state='aborted'",
                    (identity,))

    def discard_allocation(self, identity):
        """Delete one allocation row outright (used to undo an unconfirmed move).

        A migration attempt prepares its replacement-pool row only after the
        coordinator has recorded a ``pending`` move intent.  If that intent is
        never confirmed (process exit, failed attempt), recovery and a retried
        migration remove the row completely so the unconfirmed migration can
        neither pin capacity nor make a later prepare hit a stale aborted row.
        """
        check_id(identity)
        with writing(self.path) as conn:
            conn.execute('DELETE FROM allocation WHERE id=?', (identity,))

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
        the exact same voucher is idempotent.  A sealed cycle prefix rejects a
        matching new recipient even when only this bench database is reachable.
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
            if _sealed_prefix(conn, identity) is not None:
                raise RetiredIdentity(
                    'identity belongs to a sealed allocation cycle')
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
    def __init__(self, path, pools, clock=None):
        self.path = Path(path).resolve()
        if len(pools) != 2 or len({self.path, *(pool.path for pool in pools.values())}) != 3:
            raise AllocationError('use separate databases for one coordinator and two pools')
        for key in pools:
            check_id(key)
        self.pools = dict(pools)
        if clock is not None and not callable(clock):
            raise AllocationError('clock must be a callable returning Unix seconds')
        # A shared injectable time source lets one ledger's callers drive the
        # same deadline clock deterministically; the default is system time.
        self._clock = clock if clock is not None else time.time
        wal(self.path)
        with writing(self.path) as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY CHECK(id=1), pools TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS decision (id TEXT PRIMARY KEY, plan TEXT NOT NULL, state TEXT NOT NULL, done INTEGER NOT NULL, storage_site TEXT NOT NULL DEFAULT \'original\')')
            # Approval holds live in their own identifier namespace (hold_id is
            # independent of experiment and batch ids).  A 'held' row reserves
            # the whole two-pool plan as long as deadline has not passed; the
            # reservation is coordinator-ledger quota (no pool allocation
            # rows until confirmation), so an expired hold stops consuming
            # headroom on the next operation without any recover() sweep.
            # 'committed' binds the hold to one experiment identity and that
            # identity owns ordinary decision/pool allocations afterwards;
            # 'expired' is the durable terminal result of a late confirm.
            conn.execute('CREATE TABLE IF NOT EXISTS hold ('
                         'hold_id TEXT PRIMARY KEY, plan TEXT NOT NULL, '
                         'bench_units INTEGER NOT NULL, storage_units INTEGER NOT NULL, '
                         'deadline INTEGER NOT NULL, state TEXT NOT NULL, '
                         "storage_site TEXT NOT NULL DEFAULT 'original', "
                         'identity TEXT, notified INTEGER NOT NULL DEFAULT 0, '
                         'created_at TEXT NOT NULL, confirmed_at TEXT)')
            # Ledger of the one online replacement archival pool enabled for
            # this bench/storage set.  A single id=1 row: at most one
            # replacement per coordinator ledger.
            conn.execute('CREATE TABLE IF NOT EXISTS storage_rollover (id INTEGER PRIMARY KEY CHECK(id=1), replacement_path TEXT NOT NULL, created_at TEXT NOT NULL)')
            # One row per storage migration: 'pending' is an unconfirmed
            # attempt (its replacement preparation is rolled back by recover);
            # 'confirmed' owns the replacement quota and carries the deferred
            # return of the units to the original storage pool.
            conn.execute('CREATE TABLE IF NOT EXISTS storage_move (identity TEXT PRIMARY KEY, units INTEGER NOT NULL, state TEXT NOT NULL, old_released INTEGER NOT NULL DEFAULT 0, confirmed_at TEXT)')
            conn.execute('CREATE TABLE IF NOT EXISTS cancellation (id TEXT PRIMARY KEY, voucher TEXT NOT NULL UNIQUE, plan TEXT NOT NULL, storage_released INTEGER NOT NULL DEFAULT 0)')
            conn.execute('CREATE TABLE IF NOT EXISTS batch (batch_id TEXT PRIMARY KEY, input TEXT NOT NULL, result TEXT NOT NULL, state TEXT NOT NULL, created_at TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS batch_member (batch_id TEXT NOT NULL, identity TEXT NOT NULL, position INTEGER NOT NULL, plan TEXT NOT NULL, PRIMARY KEY (batch_id, identity))')
            conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS batch_member_identity_uidx ON batch_member(identity)')
            conn.execute('CREATE TABLE IF NOT EXISTS sealed_prefix (prefix TEXT PRIMARY KEY)')
            conn.execute('CREATE TABLE IF NOT EXISTS reclaimed_prefix (prefix TEXT PRIMARY KEY)')
            # Migrate ledgers created before storage routing existed: every
            # historical decision was born on the original storage pool.
            decision_columns = [row[1] for row in conn.execute(
                'PRAGMA table_info(decision)').fetchall()]
            if 'storage_site' not in decision_columns:
                conn.execute(
                    "ALTER TABLE decision ADD COLUMN storage_site TEXT NOT NULL "
                    "DEFAULT 'original'")
            configured = json.dumps({key: str(pool.path) for key, pool in pools.items()}, sort_keys=True)
            conn.execute('INSERT OR IGNORE INTO settings VALUES (1,?)', (configured,))
            if conn.execute('SELECT pools FROM settings').fetchone() != (configured,):
                raise AllocationError('coordinator pool identity changed')

    def _now(self):
        """Current clock value (Unix seconds); tests inject a shared clock."""
        return self._clock()

    def _sealed_prefixes(self):
        with closing(connect(self.path)) as conn:
            return [row[0] for row in conn.execute(
                'SELECT prefix FROM sealed_prefix')]

    def _mirror_sealed_prefixes(self):
        """Ensure every pool enforces the coordinator's sealed cycles.

        The bench mirror is mandatory because ``start_bench`` must enforce
        retirement with only that database reachable.  The storage mirror is
        opportunistic: retirement of paired allocations is already decided
        by the coordinator record.
        """
        prefixes = self._sealed_prefixes()
        self.pools['bench'].add_sealed_prefixes(prefixes)
        for name, pool in self.pools.items():
            if name == 'bench':
                continue
            try:
                pool.add_sealed_prefixes(prefixes)
            except (sqlite3.DatabaseError, OSError):
                pass

    @contextmanager
    def _exclusive(self):
        with self.path.with_suffix(self.path.suffix + '.lock').open('a+b') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    # ------------------------------------------------------------------
    # Online storage-pool rollover routing
    #
    # The bench pool is never replaced: every experiment keeps sharing the
    # original bench.  The storage half of NEW allocations is routed to the
    # durable replacement pool once ``begin_storage_rollover`` has recorded
    # it; routing is read from the coordinator ledger on every operation, so
    # a Coordinator instance opened before the rollover sees the switch and
    # a reopened ledger recovers the same routing.  Old allocations keep
    # their birth site (``decision.storage_site``) and are moved one by one
    # through ``move_storage``; the two storage pools meter independently and
    # their free capacities are never added together.
    # ------------------------------------------------------------------

    def _rollover_path(self):
        """Resolved path of the enabled replacement Pool, or None."""
        with closing(connect(self.path)) as conn:
            row = conn.execute(
                'SELECT replacement_path FROM storage_rollover WHERE id=1'
            ).fetchone()
        return row[0] if row is not None else None

    def _active_storage_site(self):
        """The site serving a brand-new storage allocation right now."""
        return 'replacement' if self._rollover_path() is not None else 'original'

    def _storage_pool_for_site(self, site):
        """The Pool that owns (or will own) one decision's storage half."""
        if site == 'replacement':
            path = self._rollover_path()
            if path is None:
                raise AllocationError('storage rollover is not enabled')
            return Pool(path)
        return self.pools['storage']

    @staticmethod
    def _path_capacity(path):
        with closing(connect(path)) as conn:
            row = conn.execute('SELECT capacity FROM config WHERE id=1').fetchone()
        return None if row is None else row[0]

    def _pool_capacity_and_used(self, pool):
        """Return ``(capacity, total non-aborted units)`` in one read."""
        with closing(connect(pool.path)) as conn:
            row = conn.execute(
                "SELECT (SELECT capacity FROM config WHERE id=1), "
                "(SELECT coalesce(sum(units), 0) FROM allocation "
                " WHERE state != 'aborted')").fetchone()
        return row[0], row[1]

    def _decision_storage_site(self, identity):
        with closing(connect(self.path)) as conn:
            row = conn.execute(
                'SELECT storage_site FROM decision WHERE id=?', (identity,)
            ).fetchone()
        return row[0] if row is not None else 'original'

    def _decide(self, identity, state):
        with writing(self.path) as conn:
            changed = conn.execute("UPDATE decision SET state=? WHERE id=? AND state='pending'", (state, identity))
            if changed.rowcount != 1:
                raise AllocationError('decision is already fixed')

    def _finish(self, identity, plan, state):
        # Route each half to the pool recorded for this decision.  Keeping
        # the (identity, plan, state) signature preserves subclass overrides
        # and the crash/recovery resume path.
        storage_site = self._decision_storage_site(identity)
        for name, units in plan.items():
            if name == 'storage':
                pool = self._storage_pool_for_site(storage_site)
            else:
                pool = self.pools[name]
            pool.finish(identity, units, state)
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
            active_site = self._active_storage_site()
            active_storage = self._storage_pool_for_site(active_site)
            with writing(self.path) as conn:
                prior = conn.execute('SELECT plan,state,done FROM decision WHERE id=?', (identity,)).fetchone()
                if prior is None and _sealed_prefix(conn, identity) is not None:
                    raise RetiredIdentity(
                        'identity belongs to a sealed allocation cycle')
            # An experiment already released through a bench voucher owns the
            # bench batch and can never become an ordinary paired allocation,
            # even if it asks for the same bench quantity.  This check is
            # inside the serialization because a reclaim pass may have erased
            # the failed history of a sealed cycle while a retry is running.
            if prior is None and self.pools['bench'].voucher_recipient(
                    identity) is not None:
                raise AllocationError(
                    'identity already started from a bench voucher')
            if prior is None:
                with writing(self.path) as conn:
                    conn.execute(
                        'INSERT INTO decision (id, plan, state, done, storage_site) '
                        "VALUES (?,?,'pending',0,?)",
                        (identity, encoded, active_site))
            if prior is not None:
                # A known identity keeps its frozen outcome even if its cycle
                # was sealed afterwards; confirmed work stays replayable.
                if prior[0] != encoded:
                    raise AllocationError('identity already used with other quantities')
                return self._resume(identity, plan, prior[1], prior[2])
            hold_totals = self._active_hold_totals(self._now())
            try:
                for name, units in plan.items():
                    if name == 'storage':
                        target = active_storage
                        # New storage half routes to the active site, so only
                        # holds born on that same site reserve against it.
                        reserved = hold_totals[active_site]
                    else:
                        target = self.pools[name]
                        # The bench pool is never rotated: every active hold
                        # reserves its bench half on the shared bench.
                        reserved = hold_totals['bench']
                    self._ensure_pool_room(target, reserved, units)
                    target.prepare(identity, units)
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

    # ------------------------------------------------------------------
    # Approval holds (dual-pool quota reservations before signature)
    #
    # A hold is a durable coordinator-ledger reservation in its own id
    # namespace.  It never writes pool allocation rows while unconfirmed:
    # every admission path adds the active hold totals to the ordinary pool
    # occupancy when deciding room.  Confirmation converts the one hold into
    # an ordinary decision plus both pool allocations for one experiment
    # identity; expiry is evaluated against the injectable clock on every
    # read, so a due unconfirmed hold frees its headroom immediately.
    # ------------------------------------------------------------------

    def _active_hold_totals(self, now):
        """Sum units reserved by currently valid unconfirmed holds.

        Returns ``{'bench': b, 'original': so, 'replacement': sr}`` where the
        storage totals are split by the site each hold was born on (pre-
        rollover holds keep reserving the original archival pool).  Rows
        already ``committed`` own ordinary allocations and are excluded;
        ``held`` rows at or past their deadline are expired and excluded too.
        """
        totals = {'bench': 0, 'original': 0, 'replacement': 0}
        with closing(connect(self.path)) as conn:
            rows = conn.execute(
                "SELECT storage_site, "
                "coalesce(sum(bench_units), 0), coalesce(sum(storage_units), 0) "
                "FROM hold WHERE state='held' AND deadline > ? "
                "GROUP BY storage_site", (now,)).fetchall()
        for site, bench_units, storage_units in rows:
            totals['bench'] += bench_units
            key = site if site in ('original', 'replacement') else 'original'
            totals[key] += storage_units
        return totals

    def _ensure_pool_room(self, pool, reserved_units, units):
        """Raise :class:`Exhausted` when ordinary rows plus holds do not fit."""
        capacity, used = self._pool_capacity_and_used(pool)
        if capacity is None:
            raise AllocationError('pool is not initialized')
        if used + reserved_units + units > capacity:
            raise Exhausted('pool cannot fit allocation alongside active holds')

    @staticmethod
    def _validate_hold_deadline(deadline):
        # Strict integer rule (bool is rejected because its type is bool).
        if type(deadline) is not int:
            raise AllocationError('hold deadline must be an integer Unix second')
        if deadline > MAX_HOLD_DEADLINE:
            raise AllocationError('hold deadline is beyond the supported range')
        return deadline

    def hold(self, hold_id, plan, *, deadline):
        """Reserve a whole two-pool plan for an approval pending signature.

        Returns ``'held'`` once both pools can keep the full amount for this
        hold (the quota is reserved from that moment on for every admission
        path), or ``'blocked'`` when either pool cannot fit the plan; a
        blocked attempt writes no ledger row and the same id may be retried.

        A accepted ``hold_id`` plus exactly the same canonical plan and
        deadline is idempotent: the resend returns the historical ``'held'``
        even after the deadline (expiry never renews the reservation), while
        any changed parameter raises :class:`AllocationError`.  Each ledger
        keeps at most ``MAX_HOLDS_PER_LEDGER`` accepted hold ids; a new id
        beyond the limit raises :class:`AllocationError`.
        """
        check_id(hold_id)
        normalized = canonical_plan(plan)
        encoded = json.dumps(dict(sorted(normalized.items())))
        self._validate_hold_deadline(deadline)
        with self._exclusive():
            now = self._clock()
            # One coordinator read connection answers the replay lookup, the
            # ledger cap, the active rollover site and the live hold totals.
            with closing(connect(self.path)) as conn:
                prior = conn.execute(
                    'SELECT plan, deadline FROM hold WHERE hold_id=?',
                    (hold_id,)).fetchone()
                if prior is None:
                    accepted = conn.execute(
                        'SELECT count(*) FROM hold').fetchone()[0]
                    rollover = conn.execute(
                        'SELECT replacement_path FROM storage_rollover WHERE id=1'
                    ).fetchone()
                    grouped = conn.execute(
                        "SELECT storage_site, "
                        "coalesce(sum(bench_units), 0), "
                        "coalesce(sum(storage_units), 0) "
                        "FROM hold WHERE state='held' AND deadline > ? "
                        'GROUP BY storage_site', (now,)).fetchall()
                else:
                    accepted = None
                    rollover = None
                    grouped = None
            if prior is not None:
                stored_plan, stored_deadline = prior
                if stored_plan != encoded or stored_deadline != deadline:
                    raise AllocationError(
                        'hold id was already used with different parameters')
                # Historical outcome is always 'held'; an expired hold is not
                # renewed and its quota is already excluded by the clock.
                return 'held'

            if deadline <= now:
                raise AllocationError('hold deadline must be in the future')
            if accepted >= MAX_HOLDS_PER_LEDGER:
                raise AllocationError(
                    f'at most {MAX_HOLDS_PER_LEDGER} hold ids may be stored '
                    'per coordinator ledger')

            site = 'replacement' if rollover is not None else 'original'
            storage_pool = (Pool(rollover[0]) if rollover is not None
                            else self.pools['storage'])
            totals = {'bench': 0, 'original': 0, 'replacement': 0}
            for row_site, bench_units, storage_units in grouped:
                totals['bench'] += bench_units
                key = row_site if row_site in ('original', 'replacement') else 'original'
                totals[key] += storage_units
            for name, units in normalized.items():
                if name == 'storage':
                    pool = storage_pool
                    reserved = totals[site]
                else:
                    pool = self.pools['bench']
                    reserved = totals['bench']
                capacity, used = self._pool_capacity_and_used(pool)
                if capacity is None:
                    raise AllocationError(f'{name} pool is not initialized')
                if used + reserved + units > capacity:
                    return 'blocked'

            created_at = datetime.now(timezone.utc).isoformat()
            with writing(self.path) as conn:
                conn.execute(
                    'INSERT INTO hold (hold_id, plan, bench_units, storage_units, '
                    'deadline, state, storage_site, identity, notified, '
                    'created_at, confirmed_at) '
                    "VALUES (?, ?, ?, ?, ?, 'held', ?, NULL, 0, ?, NULL)",
                    (hold_id, encoded, normalized['bench'],
                     normalized['storage'], deadline, site, created_at))
            return 'held'

    def confirm_hold(self, hold_id, identity, *, after_decision=None):
        """Commit one active hold's full quota to a first-time experiment.

        Before the deadline the hold is converted, in one serialized step,
        into an ordinary committed two-pool allocation owned by
        ``identity``; returns ``'committed'``.  A later resend with the same
        experiment id returns ``'committed'`` without invoking
        ``after_decision`` again; the same hold with a different experiment
        id raises :class:`AllocationError`.  An unknown hold, invalid
        arguments, an identity that already has an allocation record or has
        consumed a bench voucher are rejected by the ordinary rules; a
        sealed-prefix identity raises :class:`RetiredIdentity`.

        An unconfirmed hold at or past its deadline is expired by this call
        and returns ``'expired'`` without binding any experiment id.  Only the
        first successful confirmation invokes the zero-argument
        ``after_decision``, and it runs after the confirmation is durable and
        the coordinator lock is released, so a blocked, raising or killed
        notifier can neither undo the commit nor stall other callers.
        Contending callers for one hold have exactly one winner.
        """
        check_id(hold_id)
        check_id(identity)
        if after_decision is not None and not callable(after_decision):
            raise AllocationError('after_decision must be callable')

        should_notify = False
        with self._exclusive():
            now = self._clock()
            with closing(connect(self.path)) as conn:
                row = conn.execute(
                    'SELECT plan, deadline, state, identity, storage_site '
                    'FROM hold WHERE hold_id=?', (hold_id,)).fetchone()
            if row is None:
                raise AllocationError('unknown hold id')
            stored_plan_encoded, deadline, state, committed_identity, site = row

            if state == 'committed':
                if committed_identity != identity:
                    raise AllocationError(
                        'hold was already committed to another experiment')
                return 'committed'

            if state == 'expired' or now >= deadline:
                if state != 'expired':
                    with writing(self.path) as conn:
                        conn.execute(
                            "UPDATE hold SET state='expired' "
                            "WHERE hold_id=? AND state='held'", (hold_id,))
                return 'expired'

            # The hold is still valid: the target must be eligible for its
            # first ordinary application, exactly as reserve/admit_batch
            # enforce.  The hold id itself lives in a separate namespace.
            with closing(connect(self.path)) as conn:
                if _sealed_prefix(conn, identity) is not None:
                    raise RetiredIdentity(
                        'identity belongs to a sealed allocation cycle')
                if conn.execute(
                        'SELECT 1 FROM decision WHERE id=?',
                        (identity,)).fetchone() is not None:
                    raise AllocationError(
                        f'identity {identity!r} already has a normal allocation record')
            if self.pools['bench'].voucher_recipient(identity) is not None:
                raise AllocationError(
                    f'identity {identity!r} has already used a bench handoff voucher')

            plan = json.loads(stored_plan_encoded)
            plan = {name: int(units) for name, units in plan.items()}
            for units in plan.values():
                check_units(units)
            site = site if site in ('original', 'replacement') else 'original'
            storage_pool = self._storage_pool_for_site(site)
            decision_encoded = json.dumps(dict(sorted(plan.items())))

            # Durable pending decision first, mirroring reserve/batch: the
            # pool rows stay 'prepared' until the coordinator fixes the
            # decision, so any interruption in this window is settled by
            # recover() exactly like an ordinary allocation.
            with writing(self.path) as conn:
                conn.execute(
                    'INSERT INTO decision (id, plan, state, done, storage_site) '
                    "VALUES (?,?,'pending',0,?)",
                    (identity, decision_encoded, site))
            for name, units in plan.items():
                target = storage_pool if name == 'storage' else self.pools['bench']
                target.prepare(identity, units)

            # This one coordinator transaction is the irrevocable decision
            # point: the experiment decision and the hold transition flip
            # together.  ``done`` remains 0 until both pool commits are
            # materialized below.
            confirmed_at = datetime.now(timezone.utc).isoformat()
            with writing(self.path) as conn:
                changed = conn.execute(
                    "UPDATE decision SET state='committed' "
                    "WHERE id=? AND state='pending'", (identity,)).rowcount
                if changed != 1:
                    raise AllocationError('hold confirmation decision was not pending')
                claimed = conn.execute(
                    "UPDATE hold SET state='committed', identity=?, "
                    'confirmed_at=?, notified=1 '
                    "WHERE hold_id=? AND state='held'",
                    (identity, confirmed_at, hold_id)).rowcount
                if claimed != 1:
                    raise AllocationError('hold confirmation was not atomic')

            # Settle both pool commits and mark the decision done before the
            # lock/notification boundary; idempotent with recover() and with a
            # later reserve replay.  Storage routes through the hold's birth
            # site recorded on the decision.
            self._finish(identity, plan, 'committed')
            should_notify = after_decision is not None

        # The confirmation is irrevocable and the lock is released before the
        # zero-arg notification, exactly like batch/move confirmations: a
        # blocked, raising or killed notifier cannot stall other callers or
        # undo the commit, and a resend never notifies again.
        if should_notify:
            after_decision()
        return 'committed'

    # ------------------------------------------------------------------
    # Atomic batch admission
    # ------------------------------------------------------------------

    def _reject_batch_identity_conflicts(self, normalized):
        """Reject a new batch when any candidate identity is already bound.

        A coordinator ``decision`` row covers every ordinary reserve (including
        a capacity-rejected one) and every previously admitted batch member;
        the bench voucher ledger covers experiments that consumed a handoff
        slip and therefore never have a coordinator decision row.
        """
        with closing(connect(self.path)) as conn:
            decision_ids = {row[0] for row in conn.execute('SELECT id FROM decision')}
            batch_identities = {
                row[0] for row in conn.execute('SELECT identity FROM batch_member')}
        for identity, _plans in normalized:
            if identity in decision_ids:
                raise AllocationError(
                    f'identity {identity!r} already has a normal allocation record')
            if identity in batch_identities:
                raise AllocationError(
                    f'identity {identity!r} was already admitted by another batch')
            if self.pools['bench'].voucher_recipient(identity) is not None:
                raise AllocationError(
                    f'identity {identity!r} has already used a bench handoff voucher')

    def admit_batch(self, batch_id, candidates, *, after_decision=None):
        """Confirm one atomic batch decision and return its admitted roster.

        ``candidates`` is an ordered list of 1..12 ``(identity, plans)``
        pairs; each ``plans`` is an ordered list of 1..3 pairwise distinct
        ``{'bench': n, 'storage': n}`` plans using the same identifier and unit
        rules as :meth:`reserve`.  The optimizer admits the maximum possible
        number of experiments within the capacity available at the decision
        instant, breaking count ties by earlier candidate order and then by
        earlier plan order.  The returned list is ordered by candidate input
        order and contains ``(identity, plan)`` for every admitted experiment;
        it is empty when nothing fits.

        The first confirmation is durable (batch row plus committed member
        decisions and completed two-pool commits) before ``after_decision`` is
        invoked, and the coordinator lock is released first, so a blocking or
        failing notifier cannot stall other callers.  Re-sending the same
        ``batch_id`` with the same canonical ordered input returns the original
        roster without invoking ``after_decision``; the same id with different
        input raises :class:`AllocationError`.  Invalid input or a conflicting
        candidate identity raises :class:`AllocationError` and writes no batch
        decision.
        """
        check_id(batch_id)
        if after_decision is not None and not callable(after_decision):
            raise AllocationError('after_decision must be callable')
        normalized = validate_batch_candidates(candidates)
        input_encoded = encode_batch_input(normalized)

        chosen = []
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                record = conn.execute(
                    'SELECT input, result, state FROM batch WHERE batch_id=?',
                    (batch_id,)).fetchone()
            if record is not None:
                stored_input, result_encoded, state = record
                if stored_input != input_encoded:
                    raise AllocationError(
                        'batch id was already used with different ordered input')
                if state != 'confirmed':
                    raise AllocationError('batch decision is not confirmed')
                return decode_batch_result(result_encoded)

            # A brand-new batch under a sealed cycle id (or carrying a sealed
            # candidate identity) writes nothing: confirmation of retained,
            # non-matching batches was frozen above and still replays.
            with closing(connect(self.path)) as conn:
                if _sealed_prefix(conn, batch_id) is not None:
                    raise RetiredIdentity(
                        'batch id belongs to a sealed allocation cycle')
                if any(_sealed_prefix(conn, identity) is not None
                       for identity, _plans in normalized):
                    raise RetiredIdentity(
                        'a candidate belongs to a sealed allocation cycle')

            # All conflict checks and the capacity snapshot happen under the
            # same serialization as every reserve/cancel/recover transition.
            self._reject_batch_identity_conflicts(normalized)
            active_site = self._active_storage_site()
            active_storage = self._storage_pool_for_site(active_site)
            hold_totals = self._active_hold_totals(self._clock())
            available = {}
            for name in self.pools:
                pool = active_storage if name == 'storage' else self.pools[name]
                capacity, used = self._pool_capacity_and_used(pool)
                if capacity is None:
                    raise AllocationError(f'{name} pool is not initialized')
                # Active holds reserve their whole plan against the pool their
                # halves route to (all holds share the bench; storage is split
                # by birth site across the original/replacement pools).
                reserved = hold_totals['bench'] if name == 'bench' else hold_totals[active_site]
                available[name] = capacity - used - reserved

            codes = optimize_batch(
                normalized, available['bench'], available['storage'])
            for position, code in enumerate(codes):
                if code != BATCH_SKIP:
                    identity, plans = normalized[position]
                    chosen.append((position, identity, plans[code]))

            # Persist pending member decisions BEFORE touching the pools.  A
            # process exit in this window leaves pending decisions plus their
            # prepared rows, which recover() settles as aborts; no batch row
            # exists yet, so no partial roster can ever be confirmed.
            with writing(self.path) as conn:
                for _position, identity, plan in chosen:
                    encoded_plan = json.dumps(dict(sorted(plan.items())))
                    conn.execute(
                        'INSERT INTO decision (id, plan, state, done, storage_site) '
                        'VALUES (?, ?, ?, 0, ?)',
                        (identity, encoded_plan, 'pending', active_site))

            # Prepare both pools for every chosen member.  The selection was
            # computed against the same held accounting and this lock is held,
            # so every preparation fits; a failure here leaves the pending
            # decisions for recovery to roll back.  The storage half goes to
            # the active (possibly replacement) pool; its free capacity is
            # never combined with the original storage pool's remainder.
            for _position, identity, plan in chosen:
                for name, units in plan.items():
                    target = active_storage if name == 'storage' else self.pools[name]
                    target.prepare(identity, units)

            # Atomic batch confirmation: all member decisions become committed
            # together with the batch row, its frozen input/result and the
            # identity links.  This single transaction is the decision point.
            result_encoded = encode_batch_result(chosen)
            created_at = datetime.now(timezone.utc).isoformat()
            with writing(self.path) as conn:
                for _position, identity, plan in chosen:
                    changed = conn.execute(
                        "UPDATE decision SET state='committed' "
                        "WHERE id=? AND state='pending'",
                        (identity,)).rowcount
                    if changed != 1:
                        raise AllocationError(
                            f'batch member {identity!r} decision was not pending')
                conn.execute(
                    'INSERT INTO batch (batch_id, input, result, state, created_at) '
                    'VALUES (?, ?, ?, ?, ?)',
                    (batch_id, input_encoded, result_encoded, 'confirmed',
                     created_at))
                for position, identity, plan in chosen:
                    conn.execute(
                        'INSERT INTO batch_member '
                        '(batch_id, identity, position, plan) '
                        'VALUES (?, ?, ?, ?)',
                        (batch_id, identity, position,
                         json.dumps(plan, sort_keys=True, separators=(',', ':'))))

            # Materialize both pool commits and mark each decision done.  An
            # interruption here is completed idempotently by recover().
            for _position, identity, plan in chosen:
                self._finish(identity, plan, 'committed')

        # The lock (and every write transaction) is released before the
        # notification: the batch is already irrevocable and fully settled, so
        # a blocked/raising/notifying-killed caller cannot stall other
        # coordinators or hold the serialization lock.
        result = [(identity, dict(plan)) for _position, identity, plan in chosen]
        if after_decision is not None:
            after_decision(result)
        return result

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
                'SELECT c.id, c.plan, d.storage_site, m.state '
                'FROM cancellation c '
                'JOIN decision d ON d.id = c.id '
                'LEFT JOIN storage_move m ON m.identity = c.id '
                'WHERE c.storage_released=0 ORDER BY c.id'
            ).fetchall()
        for identity, encoded, birth_site, move_state in pending:
            plan = json.loads(encoded)
            # The voucher always carries the original plan, but the archival
            # quota must return to the pool that currently owns it: a confirmed
            # rollover move (or a decision born on the replacement) lives in
            # the replacement pool.  An already-left original pool can never
            # take the return on the ledger's behalf.
            if move_state == 'confirmed' or birth_site == 'replacement':
                target = self._storage_pool_for_site('replacement')
            else:
                target = self.pools['storage']
            # Targeted release of exactly this storage batch; the call is
            # idempotent and never touches later allocations.
            target.release(identity, plan['storage'])
            with writing(self.path) as conn:
                conn.execute(
                    'UPDATE cancellation SET storage_released=1 '
                    'WHERE id=? AND storage_released=0',
                    (identity,))

    def _recover_storage_moves(self):
        """Settle storage-rollover migration ledgers across reopen/kill.

        * A ``confirmed`` move has already deducted the replacement pool; its
          remaining duty is the deferred, targeted return of the units to the
          ORIGINAL storage pool once that pool is writable again.  Repeated
          recovery never releases twice (``old_released`` flag).
        * A ``pending`` move was never confirmed (the process died after the
          intent row / replacement preparation).  Its replacement row is
          deleted and the ledger row removed, so an unconfirmed migration can
          never permanently pin replacement capacity and the identity can be
          migrated again.
        """
        with closing(connect(self.path)) as conn:
            rows = conn.execute(
                'SELECT identity, units, state, old_released '
                'FROM storage_move ORDER BY identity'
            ).fetchall()
        if not rows:
            return
        rollover_path = self._rollover_path()
        replacement = Pool(rollover_path) if rollover_path is not None else None
        for identity, units, state, old_released in rows:
            if state != 'confirmed':
                if replacement is not None:
                    replacement.discard_allocation(identity)
                with writing(self.path) as conn:
                    conn.execute(
                        "DELETE FROM storage_move WHERE identity=? AND state='pending'",
                        (identity,))
                continue
            # Our protocol commits the replacement row before the coordinator
            # confirms, so a confirmed move normally has it committed.  Only
            # complete a still-'prepared' row (an interrupted layout); a row
            # that was later returned by a cancellation recovery is 'aborted'
            # and must be left alone.
            if replacement is not None:
                with closing(connect(replacement.path)) as pool_conn:
                    new_state = pool_conn.execute(
                        'SELECT state FROM allocation WHERE id=?',
                        (identity,)).fetchone()
                if new_state is not None and new_state[0] == 'prepared':
                    replacement.finish(identity, units, 'committed')
            if not old_released:
                self.pools['storage'].release(identity, units)
                with writing(self.path) as conn:
                    conn.execute(
                        'UPDATE storage_move SET old_released=1 '
                        'WHERE identity=? AND old_released=0',
                        (identity,))

    def recover(self):
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                queued = conn.execute('SELECT id,plan,state,done FROM decision WHERE done=0 ORDER BY id').fetchall()
            result = {identity: self._resume(identity, json.loads(plan), state, done)
                    for identity, plan, state, done in queued}
            self._recover_storage_moves()
            self._recover_cancellations()
            return result

    # ------------------------------------------------------------------
    # Online storage-pool rotation
    #
    # A rollover lets the laboratory retire the old archival pool without
    # reopening the coordinator against a different pool identity (which the
    # settings ledger refuses).  ``begin_storage_rollover`` binds one
    # independent, initialized, empty replacement Pool to this coordinator
    # ledger; from then on every NEW reserve/batch routes its storage half
    # there while the bench stays shared.  Existing allocations stay on the
    # original pool until ``move_storage`` migrates them one whole allocation
    # at a time.  The two storage pools keep independent capacity meters.
    # ------------------------------------------------------------------

    def begin_storage_rollover(self, replacement):
        """Enable ``replacement`` as the single new archival pool.

        ``replacement`` must be an independent :class:`Pool` on its own
        database file, already initialized with a capacity and completely
        empty.  At most one replacement may be enabled per coordinator
        ledger set.  Returns ``None`` on success; re-sending the exact same
        replacement pool (same resolved database path, even through a fresh
        ``Pool`` wrapper or after it has taken allocations) is idempotent and
        also returns ``None``.  A different pool or any illegal input raises
        :class:`AllocationError` and leaves the current routing unchanged.

        The routing is persisted in the coordinator database and read on every
        allocation call, so a ``Coordinator`` instance that was opened before
        this call (in this or another process) uses the replacement for its
        next ``reserve``/``admit_batch``.
        """
        if not isinstance(replacement, Pool):
            raise AllocationError(
                'storage rollover replacement must be an initialized Pool')
        replacement_path = replacement.path
        existing_paths = {self.path,
                          *(pool.path for pool in self.pools.values())}
        if replacement_path in existing_paths:
            raise AllocationError(
                'replacement storage pool must be independent of the '
                'coordinator, bench and original storage databases')
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                existing = conn.execute(
                    'SELECT replacement_path FROM storage_rollover WHERE id=1'
                ).fetchone()
            if existing is not None:
                if Path(existing[0]).resolve() == replacement_path:
                    # Same replacement re-issued: durable no-op success.  Keep
                    # the sealed-prefix mirror current as a best effort.
                    try:
                        replacement.add_sealed_prefixes(self._sealed_prefixes())
                    except (sqlite3.DatabaseError, OSError):
                        pass
                    return None
                raise AllocationError(
                    'this bench/storage ledger already has a replacement '
                    'storage pool')

            try:
                capacity = self._path_capacity(replacement_path)
            except sqlite3.DatabaseError as exc:
                raise AllocationError(
                    'replacement storage pool is not initialized') from exc
            if capacity is None:
                raise AllocationError(
                    'replacement storage pool is not initialized')
            try:
                with closing(connect(replacement_path)) as pool_conn:
                    allocation_count = pool_conn.execute(
                        'SELECT count(*) FROM allocation').fetchone()[0]
            except sqlite3.DatabaseError as exc:
                raise AllocationError(
                    'replacement storage pool database is not readable') from exc
            if allocation_count != 0:
                raise AllocationError(
                    'replacement storage pool must be empty at rollover start')

            created_at = datetime.now(timezone.utc).isoformat()
            with writing(self.path) as conn:
                conn.execute(
                    'INSERT INTO storage_rollover (id, replacement_path, '
                    'created_at) VALUES (1, ?, ?)',
                    (str(replacement_path), created_at))
            # Mirror sealed cycle prefixes into the new site too, so the
            # retirement rules stay uniform if the pool is ever opened
            # directly; the coordinator itself is the authoritative gate.
            try:
                replacement.add_sealed_prefixes(self._sealed_prefixes())
            except (sqlite3.DatabaseError, OSError):
                pass
        return None

    def storage_site(self, identity):
        """Report where one confirmed, unrevoked allocation's storage lives.

        Returns ``'original'`` for an allocation still on the old archival
        pool (including one born before the rollover that has not moved),
        ``'replacement'`` for an allocation first admitted after the rollover
        or migrated by a confirmed :meth:`move_storage`, and ``None`` when
        there is no such allocation: unknown identity, an aborted/pending
        decision, or a cancelled (revoked) allocation.
        """
        check_id(identity)
        with closing(connect(self.path)) as conn:
            row = conn.execute(
                'SELECT d.state, d.storage_site, '
                'EXISTS (SELECT 1 FROM cancellation c WHERE c.id = d.id), '
                '(SELECT m.state FROM storage_move m WHERE m.identity = d.id) '
                'FROM decision d WHERE d.id = ?',
                (identity,)).fetchone()
        if row is None:
            return None
        state, birth_site, revoked, move_state = row
        if state != 'committed' or revoked:
            return None
        if move_state == 'confirmed':
            return 'replacement'
        return birth_site if birth_site in ('original', 'replacement') else 'original'

    def move_storage(self, identity, *, after_decision=None):
        """Migrate one whole committed, uncancelled old-pool storage allocation.

        The entire recorded storage quantity of ``identity`` is moved from the
        original archival pool to the enabled replacement pool; the bench
        occupancy, the plan and any batch roster are untouched.  Returns
        ``'moved'`` when the migration is durably confirmed (and on every
        later resend for the same uncancelled identity), or ``'blocked'``
        when the replacement pool cannot fit the full quantity: in that case
        the original attribution and both pools' usage are unchanged and the
        call may be retried after replacement capacity is freed.

        Raises :class:`AllocationError` for an unknown identity, a decision
        that is not fully committed, a cancelled identity, an allocation that
        was first assigned to the replacement pool, or a ledger without an
        enabled rollover (plus invalid arguments).

        ``after_decision``, when callable, is invoked with no arguments exactly
        once, on the first confirmation only -- after the coordinator move
        record is committed, the replacement row is committed and its capacity
        deducted, and the coordinator lock has been released.  A blocked,
        raising or killed notifier cannot stall other callers or undo the
        confirmed migration; a resend does not call it again.

        Confirmation never writes the original storage pool, so it succeeds
        while that pool is temporarily unwritable as long as the coordinator
        ledger and the replacement pool are writable and the replacement has
        room.  The return of the migrated units to the original pool is
        recorded as pending and completed by :meth:`recover` once the old pool
        is writable again.  An attempt that never confirms leaves only a
        pending ledger row plus a replacement preparation, which
        :meth:`recover` (or a retried move) discards.
        """
        check_id(identity)
        if after_decision is not None and not callable(after_decision):
            raise AllocationError('after_decision must be callable')

        should_notify = False
        with self._exclusive():
            rollover_path = self._rollover_path()
            if rollover_path is None:
                raise AllocationError(
                    'storage rollover is not enabled for this ledger')
            replacement = Pool(rollover_path)

            with closing(connect(self.path)) as conn:
                decision = conn.execute(
                    'SELECT plan, state, done, storage_site '
                    'FROM decision WHERE id=?', (identity,)).fetchone()
                cancelled = conn.execute(
                    'SELECT 1 FROM cancellation WHERE id=?',
                    (identity,)).fetchone()
                move = conn.execute(
                    'SELECT state FROM storage_move WHERE identity=?',
                    (identity,)).fetchone()

            if decision is None:
                raise AllocationError('unknown allocation identity')
            encoded, state, done, birth_site = decision
            if cancelled is not None:
                raise AllocationError(
                    'cancelled allocation cannot be moved to another pool')
            if state != 'committed' or done != 1:
                raise AllocationError(
                    'only a fully committed allocation can be moved')
            if move is not None and move[0] == 'confirmed':
                # Idempotent resend: the confirmed result stands and the
                # notification is never fired a second time.
                return 'moved'
            if birth_site == 'replacement':
                raise AllocationError(
                    'allocation was first assigned to the replacement pool')

            plan = json.loads(encoded)
            units = plan['storage']
            check_units(units)

            if move is not None:
                # A stale 'pending' row belongs to an earlier attempt that
                # never confirmed (its process died).  Undo its replacement
                # preparation completely before trying again.
                replacement.discard_allocation(identity)
                with writing(self.path) as conn:
                    conn.execute(
                        "DELETE FROM storage_move WHERE identity=? "
                        "AND state='pending'", (identity,))

            # Durable intent precedes the new-pool write.  The replacement
            # prepare is also the atomic capacity gate: on Exhausted it has
            # inserted nothing, so removing the intent leaves zero footprint
            # and the original attribution/usage untouched.  Active holds
            # born on the replacement site reserve their storage quota here
            # too; pre-rollover (original-site) holds never touch this pool.
            with writing(self.path) as conn:
                conn.execute(
                    'INSERT INTO storage_move (identity, units, state, '
                    'old_released, confirmed_at) VALUES (?, ?, \'pending\', 0, NULL)',
                    (identity, units))
            try:
                hold_totals = self._active_hold_totals(self._clock())
                self._ensure_pool_room(
                    replacement, hold_totals['replacement'], units)
                replacement.prepare(identity, units)
            except Exhausted:
                with writing(self.path) as conn:
                    conn.execute(
                        "DELETE FROM storage_move WHERE identity=? "
                        "AND state='pending'", (identity,))
                return 'blocked'

            # Settle the replacement commit before the coordinator confirms so
            # that at the notification instant the new site already shows
            # the allocation and its capacity is deducted.
            replacement.finish(identity, units, 'committed')

            confirmed_at = datetime.now(timezone.utc).isoformat()
            with writing(self.path) as conn:
                changed = conn.execute(
                    "UPDATE storage_move SET state='confirmed', confirmed_at=? "
                    "WHERE identity=? AND state='pending'",
                    (confirmed_at, identity)).rowcount
                if changed != 1:
                    raise AllocationError('storage move decision was not pending')
            should_notify = after_decision is not None

        # The lock (and every write transaction) is released before the
        # notification, exactly like the batch confirmation path: the move
        # is already irrevocable and settled, so a blocked/raising/killed
        # notifier cannot stall other callers or hold the serialization lock.
        if should_notify:
            after_decision()
        return 'moved'

    # ------------------------------------------------------------------
    # Sealing a finished cycle and reclaiming its failed history
    #
    # ``seal_prefix`` freezes one experiment/batch id prefix forever: any new
    # matching reserve, batch id, batch candidate or handoff recipient is
    # refused, while every already-recorded outcome stays untouched and
    # replayable.  ``reclaim_prefix`` then erases the on-disk residue of that
    # cycle — settled aborted allocations, confirmed empty batch rosters and
    # the coordinator's decision/batch receipts for them — and compacts all
    # three databases.  Deletions are idempotent and recomputed from the
    # surviving receipts, so a killed pass simply finishes on retry; a
    # ``reclaimed_prefix`` mark makes a later re-issue a pure no-op.
    # ------------------------------------------------------------------

    def seal_prefix(self, prefix):
        """Seal one finished allocation cycle by its identifier prefix.

        ``prefix`` is 1..32 ASCII letters, digits or underscores followed by
        ``-``; it is case-sensitive and matches the beginning of experiment
        and batch ids.  At most 128 prefixes may be sealed per ledger set.
        Returns ``None``; sealing is permanent and a repeat call is a no-op.
        An invalid prefix or an over-limit ledger raises
        :class:`AllocationError`.  From the successful return on, a new
        matching ``reserve``, ``admit_batch``, sealed-batch candidate or
        ``Pool.start_bench`` raises :class:`RetiredIdentity` without writing
        occupancy or a receipt.  Confirmed work and cancelled allocations
        keep replaying, can still be cancelled and completed by
        :meth:`recover`.
        """
        check_seal_prefix(prefix)
        with self._exclusive():
            with closing(connect(self.path)) as conn:
                sealed = conn.execute(
                    'SELECT prefix FROM sealed_prefix').fetchall()
            if any(row[0] == prefix for row in sealed):
                self._mirror_sealed_prefixes()
                return None
            if len(sealed) >= MAX_SEALED_PREFIXES:
                raise AllocationError(
                    f'at most {MAX_SEALED_PREFIXES} prefixes can be sealed')
            with writing(self.path) as conn:
                conn.execute(
                    'INSERT OR IGNORE INTO sealed_prefix(prefix) VALUES (?)',
                    (prefix,))
            # Mirror to both pools before returning so the bench database
            # alone enforces retirement for start_bench.
            self._mirror_sealed_prefixes()
        return None

    def _reclaim_set(self, prefix):
        """Return the failed decisions and empty batches still to forget."""
        with closing(connect(self.path)) as conn:
            aborted = [row[0] for row in conn.execute(
                "SELECT id FROM decision WHERE state='aborted' AND done=1 "
                "AND substr(id, 1, ?) = ?", (len(prefix), prefix))]
            empty_batches = [row[0] for row in conn.execute(
                "SELECT batch_id FROM batch WHERE result='[]' AND state='confirmed' "
                "AND substr(batch_id, 1, ?) = ?", (len(prefix), prefix))]
        return aborted, empty_batches

    @staticmethod
    def _compact(path):
        with closing(connect(path)) as conn:
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            conn.execute('VACUUM')
            conn.execute('PRAGMA wal_checkpoint(TRUNCATE)')

    def reclaim_prefix(self, prefix, *, on_progress=None):
        """Release the disk space of one sealed prefix's failed history.

        ``prefix`` must already be sealed.  Completed failed allocations and
        confirmed empty batches under the prefix — including the matching
        failed rows in both pools — are deleted, and all three databases are
        compacted.  Every other prefix's receipts and all occupancy, vouchers
        and confirmed non-empty rosters are untouched.  Returns ``None``.
        A reclaim killed mid-way is resumed by a retry; sealing and
        previously returned results remain valid throughout.  ``on_progress``,
        when callable, is invoked with no arguments at least once after a
        partial slice is durable and while the whole reclaim is still
        unfinished (outside the coordinator lock).
        """
        check_seal_prefix(prefix)
        if on_progress is not None and not callable(on_progress):
            raise AllocationError('on_progress must be callable')
        notified = False
        done = False
        while not done:
            worked = False
            with self._exclusive():
                with closing(connect(self.path)) as conn:
                    if conn.execute(
                            'SELECT 1 FROM sealed_prefix WHERE prefix=?',
                            (prefix,)).fetchone() is None:
                        raise AllocationError('prefix is not sealed')
                    done = conn.execute(
                        'SELECT 1 FROM reclaimed_prefix WHERE prefix=?',
                        (prefix,)).fetchone() is not None
                if not done:
                    aborted, empty_batches = self._reclaim_set(prefix)
                    if aborted:
                        worked = True
                        for pool in self.pools.values():
                            pool.forget_failed(aborted)
                        with writing(self.path) as conn:
                            for identity in aborted:
                                conn.execute(
                                    "DELETE FROM decision "
                                    "WHERE id=? AND state='aborted'",
                                    (identity,))
                    elif empty_batches:
                        worked = True
                        with writing(self.path) as conn:
                            for batch_id in empty_batches:
                                conn.execute(
                                    "DELETE FROM batch "
                                    "WHERE batch_id=? AND result='[]'",
                                    (batch_id,))
                                conn.execute(
                                    'DELETE FROM batch_member WHERE batch_id=?',
                                    (batch_id,))
                    else:
                        for pool in self.pools.values():
                            self._compact(pool.path)
                        self._compact(self.path)
                        with writing(self.path) as conn:
                            conn.execute(
                                'INSERT OR IGNORE INTO reclaimed_prefix(prefix) '
                                'VALUES (?)', (prefix,))
                        done = True
            if not done and worked and on_progress is not None and not notified:
                # The lock is released: the durable partial slice and further
                # allocation by other callers proceed even when this
                # notification never returns.
                notified = True
                on_progress()
        return None

    # ------------------------------------------------------------------
    # Online cross-three-database disaster-recovery checkpoint
    #
    # ``backup`` fixes one real checkpoint and materializes the complete
    # logical contents of the coordinator plus both pools BEFORE the first
    # byte is written to the sink.  It never writes to the source databases
    # and never holds the coordinator lock or a SQLite read transaction while
    # the sink drains, so a slow receiver cannot stall online allocation or
    # pin the source WAL against checkpoint reclaim.
    # ------------------------------------------------------------------

    def _lock_path(self):
        return self.path.with_suffix(self.path.suffix + '.lock')

    def backup(self, sink):
        """Write one complete recoverable checkpoint to a binary ``sink``.

        ``sink`` only has to implement ``write(bytes)``; it is never seeked.
        Any error raised by the sink propagates to the caller; the source
        system's business state is untouched and its allocations continue.
        Returns the stable checkpoint identifier recorded in the package.
        """
        write = getattr(sink, 'write', None)
        if not callable(write):
            raise AllocationError('backup sink must support write(bytes)')
        if set(self.pools) != set(BACKUP_POOL_KEYS):
            raise AllocationError('backup supports the bench and storage pools')

        checkpoint_id = (
            'ckpt-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
            + '-' + secrets.token_hex(6))
        snapshot = self._capture_backup_snapshot(checkpoint_id)
        body = json.dumps(snapshot, ensure_ascii=False, sort_keys=True,
                          separators=(',', ':')).encode('utf-8')
        header = {
            'format': BACKUP_FORMAT,
            'version': BACKUP_VERSION,
            'checkpoint': checkpoint_id,
            'captured_at': snapshot['captured_at'],
            'body_len': len(body),
            'body_sha256': hashlib.sha256(body).hexdigest(),
            'source_limits': {name: self._pool_capacity(name)
                             for name in BACKUP_POOL_KEYS},
        }
        header_bytes = json.dumps(header, ensure_ascii=False, sort_keys=True,
                                 separators=(',', ':')).encode('utf-8')

        # First handed-over data: magic plus the manifest frame.  The checkpoint
        # is already fixed and every source connection/lock is released.
        write(BACKUP_MAGIC + struct.pack('>I', len(header_bytes)) + header_bytes)
        write(struct.pack('>Q', len(body)))
        for offset in range(0, len(body), BACKUP_WRITE_CHUNK):
            write(body[offset:offset + BACKUP_WRITE_CHUNK])
        return checkpoint_id

    def _pool_capacity(self, name):
        with closing(connect(self.pools[name].path)) as conn:
            row = conn.execute('SELECT capacity FROM config WHERE id=1').fetchone()
        return None if row is None else row[0]

    def _capture_backup_snapshot(self, checkpoint_id):
        snapshot = {
            'format': BACKUP_FORMAT,
            'version': BACKUP_VERSION,
            'checkpoint': checkpoint_id,
            'captured_at': datetime.now(timezone.utc).isoformat(),
            'databases': {},
        }
        # Best-effort global barrier: when the coordinator lock is free the
        # three reads happen under the same exclusive serialization as every
        # decision transition.  If a stuck coordinator already holds the lock
        # (the "decision recorded, pool commits unfinished" interruption), a
        # blocking lock would withhold the first data forever; proceed
        # lock-free instead.  The protocol's write ordering (durable decision
        # before pool preparation; committed decision after both prepares)
        # plus restore-time settlement still makes the snapshot a real,
        # recoverable checkpoint.
        lock_handle = None
        locked = False
        try:
            lock_handle = open(self._lock_path(), 'a+b')
            try:
                fcntl.flock(lock_handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
            except BlockingIOError:
                locked = False
            snapshot['databases']['coordinator'] = _dump_database(self.path)
            for name in BACKUP_POOL_KEYS:
                snapshot['databases'][name] = _dump_database(self.pools[name].path)
        finally:
            if lock_handle is not None:
                if locked:
                    try:
                        fcntl.flock(lock_handle, fcntl.LOCK_UN)
                    except OSError:
                        pass
                lock_handle.close()
        return snapshot

    @classmethod
    def restore(cls, destination, source, limits):
        """Take over from a complete backup read from binary ``source``.

        ``destination`` must not already exist and ``limits`` names the two
        new pool capacities (``{'bench': n, 'storage': n}``).  The stream is
        fully read and checksum-verified, loaded into a staging directory,
        settled exactly like ``recover()`` (durable commits are completed,
        pending/undecided preparations roll back, deferred storage releases
        run), and capacity-checked against the settled occupancy.  Only then
        is the staging directory atomically published at ``destination`` and
        a ready-to-allocate ``Coordinator`` returned.

        Every failure raises :class:`AllocationError`, removes the staging
        area and never leaves a published target; the same ``destination``
        path can be retried with a fresh backup reader and new limits.
        Restore and all later allocation touch only ``destination``.
        """
        dest = Path(destination)
        if dest.exists():
            raise AllocationError('restore destination already exists')
        target_limits = _validate_restore_limits(limits)
        _header, snapshot = _read_backup(source)

        parent = dest.parent if str(dest.parent) else Path('.')
        parent.mkdir(parents=True, exist_ok=True)
        stage = parent / ('.' + dest.name + '.restore-'
                          + str(os.getpid()) + '-' + secrets.token_hex(8))
        renamed = False
        try:
            stage.mkdir()
            bench_path = stage / 'bench.sqlite'
            storage_path = stage / 'storage.sqlite'
            coordinator_path = stage / 'coordinator.sqlite'

            # Target schema owns the new capacities and the destination paths.
            pools = {
                'bench': Pool.initialize(bench_path, target_limits['bench']),
                'storage': Pool.initialize(storage_path, target_limits['storage']),
            }
            coordinator = cls(coordinator_path, pools)

            databases = snapshot['databases']
            _load_snapshot_tables(coordinator_path, databases['coordinator'])
            _load_snapshot_tables(bench_path, databases['bench'])
            _load_snapshot_tables(storage_path, databases['storage'])

            # Honor every decision confirmed at the checkpoint: finish the
            # two-pool commits the interrupted process could not write, abort
            # decisions that never reached committed, and roll back any
            # prepared row without a settled decision.
            coordinator.recover()
            for pool in pools.values():
                with writing(pool.path) as conn:
                    conn.execute(
                        "UPDATE allocation SET state='aborted' WHERE state='prepared'")

            used = {name: sum(pool.held().values()) for name, pool in pools.items()}
            for name in BACKUP_POOL_KEYS:
                if used[name] > target_limits[name]:
                    raise AllocationError(
                        f'cannot restore backup: {name} settled occupancy '
                        f'{used[name]} exceeds requested limit {target_limits[name]}')

            # Point the coordinator settings at the paths the published
            # directory will have, before the atomic directory rename.
            final_pools = {
                name: Pool(dest / (name + '.sqlite'))
                for name in BACKUP_POOL_KEYS}
            configured = json.dumps(
                {key: str(pool.path) for key, pool in final_pools.items()},
                sort_keys=True)
            with writing(coordinator_path) as conn:
                conn.execute('UPDATE settings SET pools=? WHERE id=1', (configured,))

            os.rename(stage, dest)
            renamed = True
            return cls(dest / 'coordinator.sqlite', final_pools)
        except BaseException:
            shutil.rmtree(stage, ignore_errors=True)
            if renamed:
                # A failure while opening the published target must not leave
                # a "published" Coordinator behind.
                shutil.rmtree(dest, ignore_errors=True)
            raise


# ---------------------------------------------------------------------------
# Backup wire format and snapshot helpers
# ---------------------------------------------------------------------------

def _quote_ident(name):
    return '"' + str(name).replace('"', '""') + '"'


def _encode_cell(value):
    if isinstance(value, bytes):
        return {'__base64__': base64.b64encode(value).decode('ascii')}
    return value


def _decode_cell(value):
    if isinstance(value, dict) and set(value) == {'__base64__'}:
        return base64.b64decode(value['__base64__'].encode('ascii'))
    return value


def _dump_database(path):
    """Return a consistent logical snapshot of every user table in one DB."""
    tables = {}
    with closing(connect(path)) as conn:
        conn.execute('PRAGMA query_only=ON')
        conn.execute('BEGIN')
        master = conn.execute(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        for name, create_sql in master:
            columns = [row[1] for row in conn.execute(
                f'PRAGMA table_info({_quote_ident(name)})').fetchall()]
            rows = conn.execute(
                f'SELECT * FROM {_quote_ident(name)}').fetchall()
            tables[name] = {
                'sql': create_sql,
                'columns': columns,
                'rows': [[_encode_cell(cell) for cell in row] for row in rows],
            }
    return {'tables': tables}


def _as_binary_reader(source):
    if hasattr(source, 'read') and callable(source.read):
        return source, None
    if isinstance(source, (bytes, bytearray, memoryview)):
        return BytesIO(bytes(source)), None
    if isinstance(source, (str, os.PathLike)):
        handle = open(os.fspath(source), 'rb')
        return handle, handle.close
    raise AllocationError('restore source must be a binary read end')


def _read_exact(reader, size):
    parts = []
    remaining = size
    while remaining > 0:
        chunk = reader.read(remaining)
        if chunk is None:
            chunk = b''
        if isinstance(chunk, str):
            raise AllocationError('backup source must be binary, not text')
        if not chunk:
            raise AllocationError('truncated backup stream')
        parts.append(chunk)
        remaining -= len(chunk)
    return b''.join(parts)


def _read_backup(source):
    """Read and verify a complete backup envelope. Returns (header, snapshot)."""
    reader, closer = _as_binary_reader(source)
    try:
        # A retry may reuse a seekable reader (file/BytesIO) that was already
        # drained by a failed capacity check; start from the magic frame.
        seekable = getattr(reader, 'seekable', None)
        if callable(seekable) and seekable():
            try:
                reader.seek(0)
            except (OSError, ValueError):
                pass
        magic = _read_exact(reader, len(BACKUP_MAGIC))
        if magic != BACKUP_MAGIC:
            raise AllocationError('backup is not a Coordinator backup (bad magic)')
        header_len = struct.unpack('>I', _read_exact(reader, 4))[0]
        if header_len == 0 or header_len > BACKUP_MAX_HEADER:
            raise AllocationError('backup header frame is invalid')
        try:
            header = json.loads(
                _read_exact(reader, header_len).decode('utf-8'))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise AllocationError('backup header is corrupted') from exc
        body_len = struct.unpack('>Q', _read_exact(reader, 8))[0]
        if body_len > BACKUP_MAX_BODY:
            raise AllocationError('backup body frame is invalid')
        body = _read_exact(reader, body_len)
    finally:
        if closer is not None:
            closer()

    if not isinstance(header, dict) or header.get('format') != BACKUP_FORMAT:
        raise AllocationError('backup format is unsupported or corrupted')
    if header.get('version') != BACKUP_VERSION:
        raise AllocationError('backup version is unsupported')
    if header.get('body_sha256') != hashlib.sha256(body).hexdigest():
        raise AllocationError('backup checksum mismatch: truncated or corrupted')
    try:
        snapshot = json.loads(body.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AllocationError('backup body is corrupted') from exc
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get('databases'), dict):
        raise AllocationError('backup snapshot is invalid')
    databases = snapshot['databases']
    for key in ('coordinator', *BACKUP_POOL_KEYS):
        db = databases.get(key)
        if not isinstance(db, dict) or not isinstance(db.get('tables'), dict):
            raise AllocationError(f'backup is missing the {key} database snapshot')
    return header, snapshot


def _validate_restore_limits(limits):
    if isinstance(limits, Mapping):
        items = dict(limits)
    elif isinstance(limits, (tuple, list)) and len(limits) == len(BACKUP_POOL_KEYS):
        items = dict(zip(BACKUP_POOL_KEYS, limits))
    else:
        raise AllocationError('limits must name the bench and storage pool limits')
    if set(items) != set(BACKUP_POOL_KEYS):
        raise AllocationError('limits must provide exactly bench and storage')
    result = {}
    for name in BACKUP_POOL_KEYS:
        value = items[name]
        check_units(value)
        result[name] = value
    return result


def _load_snapshot_tables(path, dump):
    """Load a dumped database into an initialized target database.

    ``settings`` (coordinator paths) and ``config`` (pool capacity) are owned
    by the restore target and are intentionally not overwritten.  Tables that
    do not exist yet (the bench voucher ledger) are created from the dumped
    schema.
    """
    skip_tables = {'settings', 'config'}
    with writing(path) as conn:
        for table, payload in dump['tables'].items():
            if table in skip_tables or table.startswith('sqlite_'):
                continue
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (table,)).fetchone()
            if not exists:
                create_sql = payload.get('sql')
                if not isinstance(create_sql, str):
                    raise AllocationError(f'backup lacks schema for table {table}')
                conn.execute(create_sql)
            target_columns = [row[1] for row in conn.execute(
                f'PRAGMA table_info({_quote_ident(table)})').fetchall()]
            source_columns = list(payload['columns'])
            columns = [column for column in source_columns if column in target_columns]
            if not columns:
                continue
            col_sql = ','.join(_quote_ident(column) for column in columns)
            param_sql = ','.join('?' for _ in columns)
            insert_sql = (
                f'INSERT OR REPLACE INTO {_quote_ident(table)} '
                f'({col_sql}) VALUES ({param_sql})')
            source_index = {column: i for i, column in enumerate(source_columns)}
            for row in payload['rows']:
                values = [_decode_cell(row[source_index[column]]) for column in columns]
                conn.execute(insert_sql, values)
