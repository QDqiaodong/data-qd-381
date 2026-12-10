"""Tests for online archival-pool rollover and per-allocation migration."""
import json
import os
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import (  # noqa: E402
    AllocationError, Coordinator, Pool, writing,
)
import rollover_acceptance as ra  # noqa: E402

P11 = {'bench': 1, 'storage': 1}


class RolloverFixture:
    def __init__(self, testcase, bench_limit=12, old_limit=6, new_limit=6):
        self.root = Path(testcase.enterContext(TemporaryDirectory()))
        self.bench_path = self.root / 'bench.sqlite'
        self.old_path = self.root / 'storage.sqlite'
        self.new_path = self.root / 'storage-new.sqlite'
        self.coord_path = self.root / 'coordinator.sqlite'
        self.bench = Pool.initialize(self.bench_path, bench_limit)
        self.old = Pool.initialize(self.old_path, old_limit)
        self.replacement = Pool.initialize(self.new_path, new_limit)
        self.coordinator = Coordinator(
            self.coord_path,
            {'bench': self.bench, 'storage': self.old})

    def reopen(self):
        coordinator = Coordinator(
            self.coord_path,
            {'bench': Pool(self.bench_path), 'storage': Pool(self.old_path)})
        pools = {'bench': Pool(self.bench_path), 'storage': Pool(self.old_path)}
        return coordinator, pools

    def new_pool(self):
        return Pool(self.new_path)

    def rollover_row(self):
        import sqlite3
        with sqlite3.connect(self.coord_path) as conn:
            return conn.execute(
                'SELECT replacement_path FROM storage_rollover WHERE id=1'
            ).fetchone()

    def move_rows(self):
        import sqlite3
        with sqlite3.connect(self.coord_path) as conn:
            return dict((row[0], (row[1], row[2], row[3])) for row in conn.execute(
                'SELECT identity, units, state, old_released FROM storage_move'))


class BeginRolloverTests(unittest.TestCase):
    def setUp(self):
        self.fx = RolloverFixture(self)
        self.co = self.fx.coordinator
        self.new = self.fx.replacement

    def test_begin_returns_none_and_persists_binding(self):
        self.assertIsNone(self.co.begin_storage_rollover(self.new))
        row = self.fx.rollover_row()
        self.assertIsNotNone(row)
        self.assertEqual(Path(row[0]).resolve(), self.fx.new_path.resolve())

    def test_same_pool_resend_is_idempotent_through_fresh_wrapper(self):
        self.co.begin_storage_rollover(self.new)
        self.assertIsNone(self.co.begin_storage_rollover(self.new))
        # A brand-new Pool wrapper around the same database path is the same
        # replacement and re-sending must still succeed.
        self.assertIsNone(self.co.begin_storage_rollover(Pool(self.fx.new_path)))
        # The binding survives the replacement later carrying allocations.
        self.co.reserve('pioneer', P11)
        self.assertIsNone(self.co.begin_storage_rollover(Pool(self.fx.new_path)))
        self.assertEqual(len(self.fx.move_rows()), 0)

    def test_other_pool_is_rejected_and_binding_unchanged(self):
        self.co.begin_storage_rollover(self.new)
        other = Pool.initialize(self.fx.root / 'storage-other.sqlite', 6)
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover(other)
        # The original replacement remains the active routing target.
        self.assertEqual(
            Path(self.fx.rollover_row()[0]).resolve(), self.fx.new_path.resolve())
        self.assertEqual(self.co.reserve('after', P11), 'committed')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 1})
        self.assertEqual(self.fx.old.held(), {})

    def test_illegal_inputs_raise(self):
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover(None)
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover('storage-new.sqlite')
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover(42)
        # An uninitialized database wrapped as a Pool is not a Pool ledger.
        uninitialized = Pool(self.fx.root / 'uninitialized.sqlite')
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover(uninitialized)
        # A plain SQLite file without the pool config is rejected.
        import sqlite3
        plain = self.fx.root / 'plain.sqlite'
        with sqlite3.connect(plain) as conn:
            conn.execute('CREATE TABLE something (x)')
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover(Pool(plain))
        # A non-empty replacement is rejected at first enable.
        busy = Pool.initialize(self.fx.root / 'busy.sqlite', 6)
        busy.prepare('occupant', 2)
        with self.assertRaises(AllocationError):
            self.co.begin_storage_rollover(busy)
        self.assertIsNone(self.fx.rollover_row())

    def test_replacement_must_be_independent_of_existing_databases(self):
        for path in (self.fx.coord_path, self.fx.bench_path, self.fx.old_path):
            with self.subTest(path=path):
                with self.assertRaises(AllocationError):
                    self.co.begin_storage_rollover(Pool(path))
        self.assertIsNone(self.fx.rollover_row())

    def test_coordinator_still_refuses_reopening_with_replacement_as_storage(self):
        # The original problem: handing the replacement pool as the configured
        # 'storage' of the same ledger is rejected by the settings identity
        # check; rollover is the supported online path instead.
        self.co.begin_storage_rollover(self.new)
        with self.assertRaises(AllocationError):
            Coordinator(self.fx.coord_path,
                        {'bench': self.fx.bench, 'storage': self.new})
        # The normal reopen with the original two pools works and keeps the
        # durable rollover binding.
        reopened, _pools = self.fx.reopen()
        self.assertEqual(reopened._active_storage_site(), 'replacement')


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.fx = RolloverFixture(self)
        self.co = self.fx.coordinator

    def test_new_reserves_route_to_replacement_but_old_keeps_legacy(self):
        self.assertEqual(self.co.reserve('legacy', {'bench': 2, 'storage': 3}),
                         'committed')
        self.assertEqual(self.fx.old.held(), {'committed': 3})
        self.co.begin_storage_rollover(self.fx.replacement)
        # Same coordinator instance, opened before enablement.
        self.assertEqual(self.co.reserve('newbie', P11), 'committed')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 1})
        self.assertEqual(self.fx.old.held(), {'committed': 3})
        import sqlite3
        with sqlite3.connect(self.fx.coord_path) as conn:
            sites = dict(conn.execute('SELECT id, storage_site FROM decision'))
        self.assertEqual(sites['legacy'], 'original')
        self.assertEqual(sites['newbie'], 'replacement')

    def test_routing_is_durable_across_reopen(self):
        self.co.begin_storage_rollover(self.fx.replacement)
        self.assertEqual(self.co.reserve('before-close', P11), 'committed')
        reopened, _pools = self.fx.reopen()
        self.assertEqual(reopened.reserve('after-reopen', P11), 'committed')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 2})
        self.assertEqual(self.fx.old.held(), {})

    def test_two_storage_remainders_are_never_added(self):
        # Old pool has 2 free (6 used of 8); replacement has 5 free (1 used
        # of 6).  A 6-unit storage request fits neither alone and must abort
        # rather than combine 2 + 5.
        fx = RolloverFixture(self, bench_limit=12, old_limit=8, new_limit=6)
        fx.coordinator.reserve('alpha', {'bench': 4, 'storage': 4})
        fx.coordinator.reserve('beta', {'bench': 2, 'storage': 2})
        fx.coordinator.begin_storage_rollover(fx.replacement)
        fx.coordinator.reserve('pioneer', P11)
        self.assertEqual(fx.old.held(), {'committed': 6})
        self.assertEqual(fx.new_pool().held(), {'committed': 1})
        self.assertEqual(
            fx.coordinator.reserve('big', {'bench': 1, 'storage': 6}),
            'aborted')
        self.assertEqual(fx.new_pool().held(), {'committed': 1})
        self.assertEqual(fx.old.held(), {'committed': 6})

    def test_batch_optimizer_uses_only_replacement_capacity(self):
        fx = RolloverFixture(self, bench_limit=12, old_limit=4, new_limit=3)
        # Old storage is exactly full from a pre-rollover allocation.
        self.assertEqual(
            fx.coordinator.reserve('old-a', {'bench': 2, 'storage': 4}),
            'committed')
        fx.coordinator.begin_storage_rollover(fx.replacement)
        candidates = [
            ('b1', [{'bench': 1, 'storage': 3}]),
            ('b2', [P11]),
        ]
        roster = fx.coordinator.admit_batch('batch-route', candidates)
        # Max count is 1: b1's 3 storage fits the replacement exactly;
        # b1(3)+b2(1) would exceed the replacement's 3.  Tie-breaking prefers
        # the earlier candidate at equal count.
        self.assertEqual(roster, [('b1', {'bench': 1, 'storage': 3})])
        self.assertEqual(fx.new_pool().held(), {'committed': 3})
        self.assertEqual(fx.old.held(), {'committed': 4})
        # The replacement is now full: a fresh batch of 1/1s is an empty
        # durable decision and a plain reserve aborts.
        self.assertEqual(
            fx.coordinator.admit_batch(
                'batch-empty', [('z1', [P11]), ('z2', [P11])]),
            [])
        self.assertEqual(fx.coordinator.reserve('z3', P11), 'aborted')
        self.assertEqual(fx.new_pool().held(), {'committed': 3})

    def test_pre_rollover_batch_and_applications_keep_their_results(self):
        fx = RolloverFixture(self)
        cands = [('alpha', [{'bench': 4, 'storage': 4}]),
                 ('beta', [{'bench': 2, 'storage': 2}])]
        roster = fx.coordinator.admit_batch('legacy-batch', cands)
        fx.coordinator.begin_storage_rollover(fx.replacement)
        self.assertEqual(fx.coordinator.admit_batch('legacy-batch', cands), roster)
        self.assertEqual(
            fx.coordinator.reserve('alpha', {'bench': 4, 'storage': 4}),
            'committed')
        self.assertEqual(
            fx.coordinator.reserve('beta', {'bench': 2, 'storage': 2}),
            'committed')


class StorageSiteTests(unittest.TestCase):
    def setUp(self):
        self.fx = RolloverFixture(self)
        self.co = self.fx.coordinator
        self.co.reserve('alpha', {'bench': 4, 'storage': 4})
        self.co.reserve('beta', {'bench': 2, 'storage': 2})
        self.co.begin_storage_rollover(self.fx.replacement)
        self.co.reserve('newborn', P11)

    def test_site_matrix(self):
        self.assertIsNone(self.co.storage_site('unknown'))
        self.assertEqual(self.co.storage_site('alpha'), 'original')
        self.assertEqual(self.co.storage_site('beta'), 'original')
        self.assertEqual(self.co.storage_site('newborn'), 'replacement')
        self.co.move_storage('alpha')
        self.assertEqual(self.co.storage_site('alpha'), 'replacement')
        # Cancelling revokes the allocation: no site is reported.
        voucher = self.co.cancel('beta')
        self.assertTrue(voucher)
        self.assertIsNone(self.co.storage_site('beta'))
        self.co.recover()
        self.assertIsNone(self.co.storage_site('beta'))

    def test_invalid_identity_raises(self):
        with self.assertRaises(AllocationError):
            self.co.storage_site('not an id')


class MoveStorageTests(unittest.TestCase):
    def setUp(self):
        self.fx = RolloverFixture(self)
        self.co = self.fx.coordinator
        self.co.reserve('alpha', {'bench': 4, 'storage': 4})
        self.co.reserve('beta', {'bench': 2, 'storage': 2})
        self.co.begin_storage_rollover(self.fx.replacement)
        self.co.reserve('pioneer', P11)

    def test_move_happy_path_ledger_sites_and_deferred_old_return(self):
        notices = []
        result = self.co.move_storage(
            'alpha', after_decision=lambda: notices.append(
                (self.co.storage_site('alpha'), self.fx.new_pool().held())))
        self.assertEqual(result, 'moved')
        self.assertEqual(notices, [('replacement', {'committed': 5})])
        self.assertEqual(self.co.storage_site('alpha'), 'replacement')
        self.assertEqual(self.co.storage_site('beta'), 'original')
        # New pool owns the committed 4; old pool still shows alpha until
        # recover completes the deferred return.
        self.assertEqual(self.fx.new_pool().held(), {'committed': 5})
        self.assertEqual(self.fx.old.held(), {'committed': 6})
        rows = self.fx.move_rows()
        self.assertEqual(rows['alpha'], (4, 'confirmed', 0))
        # Bench occupancy and plan are untouched (alpha 4 + beta 2 + pioneer 1).
        self.assertEqual(self.fx.bench.held(), {'committed': 7})
        import sqlite3
        with sqlite3.connect(self.fx.coord_path) as conn:
            plan = conn.execute(
                "SELECT plan FROM decision WHERE id='alpha'").fetchone()[0]
        self.assertEqual(json.loads(plan), {'bench': 4, 'storage': 4})

    def test_resend_is_moved_and_notification_fires_once(self):
        calls = []
        self.assertEqual(
            self.co.move_storage('alpha', after_decision=lambda: calls.append(1)),
            'moved')
        self.assertEqual(
            self.co.move_storage('alpha', after_decision=lambda: calls.append(1)),
            'moved')
        self.assertEqual(self.co.move_storage('alpha'), 'moved')
        self.assertEqual(calls, [1])
        self.assertEqual(self.fx.move_rows()['alpha'], (4, 'confirmed', 0))

    def test_blocked_returns_blocked_without_footprint_and_retries(self):
        # Replacement is full from pioneer 1 + alpha 4 after moving alpha;
        # beta needs 2 and cannot fit.
        self.assertEqual(self.co.move_storage('alpha'), 'moved')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 5})
        self.assertEqual(self.co.move_storage('beta'), 'blocked')
        self.assertEqual(self.co.storage_site('beta'), 'original')
        self.assertEqual(self.fx.old.held(), {'committed': 6})
        self.assertEqual(self.fx.new_pool().held(), {'committed': 5})
        self.assertNotIn('beta', self.fx.move_rows())
        # Free replacement capacity by cancelling the pioneer (a
        # replacement-born allocation) and completing its return.
        voucher = self.co.cancel('pioneer')
        self.assertTrue(voucher)
        self.assertEqual(self.co.recover(), {})
        self.assertEqual(self.fx.new_pool().held(), {'committed': 4})
        # Beta's 2 now fits (4 + 2 = 6).
        self.assertEqual(self.co.move_storage('beta'), 'moved')
        self.assertEqual(self.co.storage_site('beta'), 'replacement')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 6})

    def test_blocked_when_replacement_short_by_one(self):
        # New pool capacity 6, only pioneer 1 used; moving beta (2) fits, but
        # a 6-unit old allocation cannot.
        self.assertEqual(self.co.move_storage('beta'), 'moved')  # 1+2=3
        big_root = Path(self.enterContext(TemporaryDirectory()))
        fx = RolloverFixture(self, bench_limit=12, old_limit=6, new_limit=6)
        fx.coordinator.reserve('huge', {'bench': 1, 'storage': 6})
        fx.coordinator.begin_storage_rollover(fx.replacement)
        fx.coordinator.reserve('seat', P11)  # new holds 1
        self.assertEqual(fx.coordinator.move_storage('huge'), 'blocked')
        self.assertEqual(fx.coordinator.storage_site('huge'), 'original')
        self.assertEqual(fx.new_pool().held(), {'committed': 1})

    def test_error_cases(self):
        # Rollover not enabled.
        fresh = RolloverFixture(self)
        fresh.coordinator.reserve('x', P11)
        with self.assertRaises(AllocationError):
            fresh.coordinator.move_storage('x')
        # Unknown / invalid identity after enablement.
        with self.assertRaises(AllocationError):
            self.co.move_storage('ghost')
        with self.assertRaises(AllocationError):
            self.co.move_storage('bad id!')
        # Capacity-rejected (aborted) allocation.
        self.assertEqual(
            self.co.reserve('rejected', {'bench': 1, 'storage': 99}),
            'aborted')
        with self.assertRaises(AllocationError):
            self.co.move_storage('rejected')
        # Pending and committed-but-done=0 decisions are not fully submitted.
        import sqlite3
        with writing(self.fx.coord_path) as conn:
            conn.execute(
                "INSERT INTO decision (id,plan,state,done,storage_site) "
                "VALUES ('pending-one','{\"bench\":1,\"storage\":1}','pending',0,'original')")
            conn.execute(
                "INSERT INTO decision (id,plan,state,done,storage_site) "
                "VALUES ('half-done','{\"bench\":1,\"storage\":1}','committed',0,'original')")
        with self.assertRaises(AllocationError):
            self.co.move_storage('pending-one')
        with self.assertRaises(AllocationError):
            self.co.move_storage('half-done')
        # Cancelled allocation cannot move (even though it is committed).
        self.co.cancel('beta')
        with self.assertRaises(AllocationError):
            self.co.move_storage('beta')
        # An allocation born on the replacement cannot be "migrated".
        with self.assertRaises(AllocationError):
            self.co.move_storage('pioneer')
        # Non-callable notification.
        with self.assertRaises(AllocationError):
            self.co.move_storage('alpha', after_decision='nope')

    def test_old_pool_unwritable_does_not_block_confirmation(self):
        # Deterministic version: the confirmation path never touches the
        # original storage pool object.
        self.co.pools['storage'] = None  # type: ignore[assignment]
        try:
            self.assertEqual(self.co.move_storage('alpha'), 'moved')
            self.assertEqual(self.co.storage_site('alpha'), 'replacement')
        finally:
            self.co.pools['storage'] = self.fx.old
        # Recovery completes the old-pool return once the object is back.
        self.assertEqual(self.co.recover(), {})
        self.assertEqual(self.fx.old.held(), {'committed': 2})

    def test_permission_fault_on_old_pool_still_allows_move(self):
        old_path = self.fx.old_path
        enforced = False
        try:
            for victim in self.fx.root.glob(old_path.name + '*'):
                os.chmod(victim, 0o444)
            try:
                fd = os.open(old_path, os.O_RDWR)
            except OSError:
                enforced = True
            else:
                os.close(fd)
            if enforced:
                notices = []
                self.assertEqual(
                    self.co.move_storage(
                        'alpha', after_decision=lambda: notices.append(1)),
                    'moved')
                self.assertEqual(notices, [1])
                self.assertEqual(self.fx.new_pool().held(), {'committed': 5})
        finally:
            for victim in self.fx.root.glob('*.sqlite*'):
                os.chmod(victim, 0o644)
        if enforced:
            self.assertEqual(self.co.recover(), {})
            self.assertEqual(self.fx.old.held(), {'committed': 2})

    def test_blocked_notifier_does_not_stall_concurrent_reserves(self):
        # Capacity layout mirrors the acceptance: alpha 4 moves onto a new
        # pool already holding pioneer 1 -> new holds 5; two 1/1 reserves then
        # get committed and aborted.
        notified = threading.Event()
        release = threading.Event()
        outcome = {}

        def notify():
            outcome['site_at_notify'] = self.co.storage_site('alpha')
            outcome['held_at_notify'] = self.fx.new_pool().held()
            notified.set()
            release.wait(timeout=10)

        def mover():
            outcome['move'] = self.co.move_storage(
                'alpha', after_decision=notify)

        thread = threading.Thread(target=mover)
        thread.start()
        try:
            self.assertTrue(notified.wait(timeout=10), 'notifier never fired')
            self.assertEqual(outcome['site_at_notify'], 'replacement')
            self.assertEqual(outcome['held_at_notify'], {'committed': 5})
            started = time.perf_counter()
            first = self.co.reserve('thread-one', P11)
            second = self.co.reserve('thread-two', P11)
            elapsed = time.perf_counter() - started
            self.assertEqual((first, second), ('committed', 'aborted'))
            self.assertLess(elapsed, 2.0)
            self.assertEqual(self.fx.new_pool().held(), {'committed': 6})
        finally:
            release.set()
            thread.join(timeout=10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(outcome['move'], 'moved')

    def test_confirmed_move_survives_reopen_and_recover(self):
        self.assertEqual(self.co.move_storage('alpha'), 'moved')
        reopened, pools = self.fx.reopen()
        self.assertEqual(reopened.storage_site('alpha'), 'replacement')
        # First recovery completes the deferred old-pool return.
        self.assertEqual(reopened.recover(), {})
        self.assertEqual(pools['storage'].held(), {'committed': 2})
        self.assertEqual(self.fx.new_pool().held(), {'committed': 5})
        # Repeated recovery is stable and never double-returns.
        self.assertEqual(reopened.recover(), {})
        self.assertEqual(pools['storage'].held(), {'committed': 2})
        self.assertEqual(reopened.move_storage('alpha'), 'moved')

    def test_unconfirmed_pending_move_is_rolled_back_by_recover(self):
        # Fabricate the state of a move that died after recording pending
        # intent and preparing the replacement row.
        self.fx.replacement.prepare('alpha', 4)
        with writing(self.fx.coord_path) as conn:
            conn.execute(
                "INSERT INTO storage_move (identity,units,state,old_released,"
                "confirmed_at) VALUES ('alpha',4,'pending',0,NULL)")
        self.assertEqual(self.fx.new_pool().held(), {'committed': 1, 'prepared': 4})
        self.assertEqual(self.co.recover(), {})
        # The discarded preparation is gone; the pre-existing pioneer unit
        # keeps counting and nothing is pinned by the unconfirmed move.
        self.assertEqual(self.fx.new_pool().held(), {'committed': 1})
        self.assertEqual(self.fx.move_rows(), {})
        # The old allocation is untouched and the migration can now confirm.
        self.assertEqual(self.fx.old.held(), {'committed': 6})
        self.assertEqual(self.co.move_storage('alpha'), 'moved')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 5})

    def test_stale_pending_move_is_self_healed_by_retry(self):
        self.fx.replacement.prepare('alpha', 4)
        with writing(self.fx.coord_path) as conn:
            conn.execute(
                "INSERT INTO storage_move (identity,units,state,old_released,"
                "confirmed_at) VALUES ('alpha',4,'pending',0,NULL)")
        # A direct retry discards the stale preparation and confirms fresh.
        self.assertEqual(self.co.move_storage('alpha'), 'moved')
        self.assertEqual(self.fx.new_pool().held(), {'committed': 5})
        self.assertEqual(self.fx.move_rows()['alpha'][2], 0)

    def test_cancel_after_move_returns_quota_to_replacement(self):
        self.co.move_storage('alpha')
        voucher = self.co.cancel('alpha')
        self.assertTrue(voucher)
        # One recover pass drains both queues: the move's old-pool return and
        # the cancellation's current-site (replacement) return.
        self.assertEqual(self.co.recover(), {})
        self.assertEqual(self.fx.old.held(), {'committed': 2})
        self.assertEqual(self.fx.new_pool().held(), {'committed': 1})
        # The voucher is stable and the revoked identity stays unqueryable.
        self.assertEqual(self.co.cancel('alpha'), voucher)
        self.assertIsNone(self.co.storage_site('alpha'))
        self.assertEqual(self.co.recover(), {})
        self.assertEqual(self.fx.old.held(), {'committed': 2})
        self.assertEqual(self.fx.new_pool().held(), {'committed': 1})

    def test_batch_roster_untouched_by_moves(self):
        # A batch confirmed BEFORE the rollover owns alpha/beta on the old
        # pool; migrating both afterwards must not alter its frozen roster
        # or its batch links, and the shared bench stays occupied as before.
        fx = RolloverFixture(self)
        co = fx.coordinator
        cands = [('alpha', [{'bench': 4, 'storage': 4}]),
                 ('beta', [{'bench': 2, 'storage': 2}])]
        roster = co.admit_batch('moved-batch', cands)
        self.assertEqual(fx.bench.held(), {'committed': 6})
        co.begin_storage_rollover(fx.replacement)
        self.assertEqual(co.move_storage('alpha'), 'moved')
        self.assertEqual(co.move_storage('beta'), 'moved')
        # The frozen roster and batch links are unchanged.
        self.assertEqual(co.admit_batch('moved-batch', cands), roster)
        import sqlite3
        with sqlite3.connect(fx.coord_path) as conn:
            members = conn.execute(
                'SELECT identity, position FROM batch_member '
                'WHERE batch_id=? ORDER BY position', ('moved-batch',)).fetchall()
        self.assertEqual(members, [('alpha', 0), ('beta', 1)])
        # Bench batch occupancy is unchanged by either migration.
        self.assertEqual(fx.bench.held(), {'committed': 6})
        # The migrated storage lives entirely in the replacement.
        self.assertEqual(fx.new_pool().held(), {'committed': 6})


class RolloverRecoveryTests(unittest.TestCase):
    def test_pending_replacement_decision_is_aborted_by_reopen_recover(self):
        fx = RolloverFixture(self)
        co = fx.coordinator
        co.begin_storage_rollover(fx.replacement)
        # Crash window: pending decision row plus both pool preparations,
        # before the coordinator decision was fixed.
        with writing(fx.coord_path) as conn:
            conn.execute(
                "INSERT INTO decision (id,plan,state,done,storage_site) "
                "VALUES ('crashed', ?, 'pending', 0, 'replacement')",
                (json.dumps({'bench': 1, 'storage': 2}),))
        fx.bench.prepare('crashed', 1)
        fx.new_pool().prepare('crashed', 2)

        reopened, pools = fx.reopen()
        self.assertEqual(reopened.recover(), {'crashed': 'aborted'})
        self.assertEqual(pools['bench'].held(), {})
        self.assertEqual(Pool(fx.new_path).held(), {})
        self.assertEqual(reopened.recover(), {})

    def test_committed_but_unfinished_replacement_commit_is_completed(self):
        fx = RolloverFixture(self)
        co = fx.coordinator
        co.begin_storage_rollover(fx.replacement)
        # Crash after the durable committed decision but before done=1 and
        # before the replacement pool commit was finished.
        with writing(fx.coord_path) as conn:
            conn.execute(
                "INSERT INTO decision (id,plan,state,done,storage_site) "
                "VALUES ('half-done', ?, 'committed', 0, 'replacement')",
                (json.dumps({'bench': 1, 'storage': 2}),))
        fx.bench.prepare('half-done', 1)
        fx.new_pool().prepare('half-done', 2)

        reopened, pools = fx.reopen()
        self.assertEqual(reopened.recover(), {'half-done': 'committed'})
        self.assertEqual(pools['bench'].held(), {'committed': 1})
        self.assertEqual(Pool(fx.new_path).held(), {'committed': 2})
        self.assertEqual(reopened.storage_site('half-done'), 'replacement')
        self.assertEqual(reopened.recover(), {})


class NoRolloverCompatibilityTests(unittest.TestCase):
    def test_ledger_without_rollover_keeps_original_cancel_recover(self):
        fx = RolloverFixture(self)
        co = fx.coordinator
        self.assertEqual(co.reserve('orig', {'bench': 4, 'storage': 3}),
                         'committed')
        voucher = co.cancel('orig')
        self.assertTrue(voucher)
        self.assertEqual(co.recover(), {})
        self.assertEqual(fx.old.held(), {})
        self.assertEqual(fx.bench.held(), {'committed': 4})
        # The replacement pool was never touched and no rollover row exists.
        self.assertEqual(fx.new_pool().held(), {})
        self.assertIsNone(fx.rollover_row())
        self.assertEqual(co.storage_site('orig'), None)  # revoked
        self.assertEqual(co.reserve('orig', {'bench': 4, 'storage': 3}),
                         'committed')
        self.assertEqual(co.cancel('orig'), voucher)

    def test_acceptance_script_end_to_end(self):
        proc = subprocess.run(
            [sys.executable, '-B',
             str(PROJECT / 'rollover_acceptance.py')],
            cwd=str(PROJECT), capture_output=True, text=True, timeout=120)
        output = proc.stdout + proc.stderr
        self.assertEqual(proc.returncode, 0, output)
        if os.geteuid() == 0:
            self.assertIn('SKIP', output)
        else:
            self.assertIn('ROLLOVER ACCEPTANCE PASSED', proc.stdout)
            self.assertIn('signal -9', proc.stdout)


if __name__ == '__main__':
    unittest.main(verbosity=2)
