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

IDENTITY = re.compile(r'[A-Za-z0-9_-]{1,64}')
MAX_UNITS = 1000000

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
            conn.execute('CREATE TABLE IF NOT EXISTS batch (batch_id TEXT PRIMARY KEY, input TEXT NOT NULL, result TEXT NOT NULL, state TEXT NOT NULL, created_at TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS batch_member (batch_id TEXT NOT NULL, identity TEXT NOT NULL, position INTEGER NOT NULL, plan TEXT NOT NULL, PRIMARY KEY (batch_id, identity))')
            conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS batch_member_identity_uidx ON batch_member(identity)')
            conn.execute('CREATE TABLE IF NOT EXISTS sealed_prefix (prefix TEXT PRIMARY KEY)')
            conn.execute('CREATE TABLE IF NOT EXISTS reclaimed_prefix (prefix TEXT PRIMARY KEY)')
            configured = json.dumps({key: str(pool.path) for key, pool in pools.items()}, sort_keys=True)
            conn.execute('INSERT OR IGNORE INTO settings VALUES (1,?)', (configured,))
            if conn.execute('SELECT pools FROM settings').fetchone() != (configured,):
                raise AllocationError('coordinator pool identity changed')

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
                    conn.execute("INSERT INTO decision VALUES (?,?,'pending',0)", (identity, encoded))
            if prior is not None:
                # A known identity keeps its frozen outcome even if its cycle
                # was sealed afterwards; confirmed work stays replayable.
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
            available = {}
            for name in self.pools:
                capacity = self._pool_capacity(name)
                if capacity is None:
                    raise AllocationError(f'{name} pool is not initialized')
                used = sum(self.pools[name].held().values())
                available[name] = capacity - used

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
                        'INSERT INTO decision (id, plan, state, done) '
                        'VALUES (?, ?, ?, 0)',
                        (identity, encoded_plan, 'pending'))

            # Prepare both pools for every chosen member.  The selection was
            # computed against the same held accounting and this lock is held,
            # so every preparation fits; a failure here leaves the pending
            # decisions for recovery to roll back.
            for _position, identity, plan in chosen:
                for name, units in plan.items():
                    self.pools[name].prepare(identity, units)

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
