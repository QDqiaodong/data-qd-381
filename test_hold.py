"""Tests for dual-pool approval holds (Coordinator.hold / confirm_hold)."""
import json
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import (  # noqa: E402
    AllocationError,
    Coordinator,
    Pool,
    RetiredIdentity,
    MAX_HOLDS_PER_LEDGER,
)
import hold_acceptance as ha  # noqa: E402

P11 = {'bench': 1, 'storage': 1}
P33 = {'bench': 3, 'storage': 3}


class MutableClock:
    def __init__(self, value=1_000_000):
        self.value = value

    def __call__(self):
        return self.value


def build_system(root: Path, clock=None, bench_limit=20, storage_limit=20,
                 create=True):
    if create:
        bench = Pool.initialize(root / 'bench.sqlite', bench_limit)
        storage = Pool.initialize(root / 'storage.sqlite', storage_limit)
    else:
        bench = Pool(root / 'bench.sqlite')
        storage = Pool(root / 'storage.sqlite')
    coordinator = Coordinator(root / 'coordinator.sqlite',
                              {'bench': bench, 'storage': storage},
                              clock=clock)
    return coordinator, {'bench': bench, 'storage': storage}


class HoldBasicsTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.clock = MutableClock()
        self.coordinator, self.pools = build_system(
            self.root, self.clock, bench_limit=9, storage_limit=8)
        self.deadline = self.clock.value + 1000

    def test_hold_returns_held_and_reserves_both_pools(self):
        self.assertEqual(
            self.coordinator.hold('h1', P33, deadline=self.deadline), 'held')
        # The reserved 3/3 is invisible as ordinary pool rows but blocks the
        # remaining headroom exactly: 3 held + 6 new == 9 bench.
        self.assertEqual(
            self.coordinator.reserve('six', {'bench': 6, 'storage': 5}),
            'committed')  # bench 3+6=9; storage 3+5=8
        self.assertEqual(
            self.coordinator.reserve('one-more', P11), 'aborted')
        self.assertEqual(sum(self.pools['bench'].held().values()), 6)
        self.assertEqual(sum(self.pools['storage'].held().values()), 5)

    def test_blocked_when_bench_cannot_fit_and_leaves_no_row(self):
        self.assertEqual(
            self.coordinator.hold('big-bench', {'bench': 10, 'storage': 1},
                                  deadline=self.deadline),
            'blocked')
        with sqlite3.connect(self.root / 'coordinator.sqlite') as conn:
            self.assertEqual(
                conn.execute('SELECT count(*) FROM hold').fetchone()[0], 0)
        self.assertEqual(self.pools['bench'].held(), {})
        self.assertEqual(self.pools['storage'].held(), {})

    def test_blocked_when_storage_cannot_fit(self):
        small_root = Path(self.enterContext(TemporaryDirectory()))
        coord, pools = build_system(small_root, MutableClock(),
                                    bench_limit=8, storage_limit=5)
        self.assertEqual(
            coord.hold('big-storage', {'bench': 1, 'storage': 6},
                       deadline=2_000_000),
            'blocked')
        self.assertEqual(pools['storage'].held(), {})

    def test_blocked_id_can_retry_same_id_after_reservation_expires(self):
        clock = MutableClock(1000)
        root = Path(self.enterContext(TemporaryDirectory()))
        coord, _pools = build_system(root, clock, bench_limit=5, storage_limit=5)
        self.assertEqual(coord.hold('h1', P33, deadline=2000), 'held')
        # h2 cannot fit beside the active h1: 3 + 3 > 5.
        self.assertEqual(coord.hold('h2', P33, deadline=3000), 'blocked')
        with sqlite3.connect(root / 'coordinator.sqlite') as conn:
            self.assertEqual(conn.execute('SELECT count(*) FROM hold').fetchone()[0], 1)
        # Advance to h1's expiry second; h2's identical retry now fits and is
        # accepted under the same original hold id.
        clock.value = 2000
        self.assertEqual(coord.hold('h2', P33, deadline=3000), 'held')
        with sqlite3.connect(root / 'coordinator.sqlite') as conn:
            self.assertEqual(conn.execute(
                "SELECT state FROM hold WHERE hold_id='h2'").fetchone()[0],
                'held')

    def test_same_id_same_params_is_idempotent(self):
        for _ in range(3):
            self.assertEqual(
                self.coordinator.hold('h1', dict(P33), deadline=self.deadline),
                'held')
        with sqlite3.connect(self.root / 'coordinator.sqlite') as conn:
            self.assertEqual(
                conn.execute('SELECT count(*) FROM hold').fetchone()[0], 1)

    def test_replay_after_expiry_returns_historical_held_and_does_not_renew(self):
        clock = MutableClock(1000)
        root = Path(self.enterContext(TemporaryDirectory()))
        coord, pools = build_system(root, clock, bench_limit=4, storage_limit=4)
        deadline = 1100
        self.assertEqual(coord.hold('h1', P33, deadline=deadline), 'held')
        # While active the hold leaves only 1 unit per pool.
        self.assertEqual(coord.reserve('ordinary', P11), 'committed')
        self.assertEqual(
            coord.reserve('crowded', {'bench': 1, 'storage': 2}), 'aborted')
        # At the deadline second the hold expires immediately for new entries.
        clock.value = deadline
        self.assertEqual(coord.hold('h1', P33, deadline=deadline), 'held')
        self.assertEqual(coord.reserve('newbie', P11), 'committed')
        # The stored deadline was not renewed.
        with sqlite3.connect(root / 'coordinator.sqlite') as conn:
            self.assertEqual(
                conn.execute('SELECT deadline, state FROM hold WHERE hold_id=?',
                             ('h1',)).fetchone(),
                (deadline, 'held'))
        self.assertEqual(sum(pools['bench'].held().values()), 2)

    def test_changed_plan_or_deadline_rejected(self):
        self.coordinator.hold('h1', P33, deadline=self.deadline)
        with self.assertRaisesRegex(AllocationError, 'different parameters'):
            self.coordinator.hold('h1', {'bench': 4, 'storage': 3},
                                   deadline=self.deadline)
        with self.assertRaisesRegex(AllocationError, 'different parameters'):
            self.coordinator.hold('h1', P33, deadline=self.deadline + 1)
        # The original parameters still replay.
        self.assertEqual(
            self.coordinator.hold('h1', P33, deadline=self.deadline), 'held')

    def test_invalid_hold_arguments(self):
        future = self.deadline
        for bad_id in ('', 'bad id', 'bad/id', 'x' * 65, '中文-id', 'a.b'):
            with self.assertRaises(AllocationError):
                self.coordinator.hold(bad_id, P11, deadline=future)
        for bad_plan in (
            None,
            [1, 1],
            {'bench': 1},
            {'bench': 1, 'storage': 1, 'extra': 1},
            {'bench': 0, 'storage': 1},
            {'bench': -1, 'storage': 1},
            {'bench': 1000001, 'storage': 1},
            {'bench': 1.5, 'storage': 1},
            {'bench': True, 'storage': 1},
        ):
            with self.assertRaises(AllocationError):
                self.coordinator.hold('hbad', bad_plan, deadline=future)
        # Deadline must be a strict integer, strictly in the future, in range.
        for bad_deadline in (
            1_000_000,          # equal to the fixed clock
            999_999,            # past
            1_000_000.5,        # float
            '2000000',          # string
            True,               # bool is not an int here
            (1 << 63),          # above the signed 64-bit max
        ):
            with self.assertRaises(AllocationError):
                self.coordinator.hold('hdead', P11, deadline=bad_deadline)

    def test_clock_must_be_callable(self):
        with self.assertRaises(AllocationError):
            Coordinator(self.root / 'c2.sqlite', self.pools, clock=12345)

    def test_hold_limit_is_enforced(self):
        # Patch the bound so the ledger-cap logic is exercised quickly; the
        # real constant is 4096 (verified separately at full scale).
        with mock.patch('capacity.MAX_HOLDS_PER_LEDGER', 5):
            for i in range(5):
                self.assertEqual(
                    self.coordinator.hold(f'h{i}', P11,
                                           deadline=self.deadline), 'held')
            with self.assertRaisesRegex(AllocationError, '4096|at most 5'):
                self.coordinator.hold('h-over', P11, deadline=self.deadline)
            # Existing ids keep replaying at the cap.
            self.assertEqual(
                self.coordinator.hold('h0', P11, deadline=self.deadline),
                'held')

    def test_real_limit_constant_is_4096(self):
        self.assertEqual(MAX_HOLDS_PER_LEDGER, 4096)


class ConfirmHoldTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.clock = MutableClock(2_000_000_000)
        self.coordinator, self.pools = build_system(
            self.root, self.clock, bench_limit=9, storage_limit=8)
        self.deadline = self.clock.value + 100

    def _hold(self, hold_id='h1', plan=P33, deadline=None):
        return self.coordinator.hold(
            hold_id, plan, deadline=self.deadline if deadline is None else deadline)

    def test_confirm_happy_path_becomes_ordinary_allocation(self):
        self._hold()
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'approved-a'), 'committed')
        bench = self.pools['bench'].held()
        storage = self.pools['storage'].held()
        self.assertEqual(bench, {'committed': 3})
        self.assertEqual(storage, {'committed': 3})
        # Ordinary reserve replay and plan immutability.
        self.assertEqual(
            self.coordinator.reserve('approved-a', dict(P33)), 'committed')
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('approved-a', P11)
        with sqlite3.connect(self.root / 'coordinator.sqlite') as conn:
            row = conn.execute(
                'SELECT state, identity, notified FROM hold WHERE hold_id=?',
                ('h1',)).fetchone()
            self.assertEqual(row, ('committed', 'approved-a', 1))
            decision = conn.execute(
                'SELECT state, done, storage_site FROM decision WHERE id=?',
                ('approved-a',)).fetchone()
            self.assertEqual(decision, ('committed', 1, 'original'))

    def test_confirm_resend_same_identity_notifies_once(self):
        self._hold()
        calls = []
        cb = lambda: calls.append(1)
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'approved-a', after_decision=cb),
            'committed')
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'approved-a', after_decision=cb),
            'committed')
        self.assertEqual(calls, [1])
        self.assertEqual(
            self.coordinator.confirm_hold(
                'h1', 'approved-a', after_decision=lambda: calls.append(2)),
            'committed')
        self.assertEqual(calls, [1])

    def test_confirm_same_hold_different_identity_rejected(self):
        self._hold()
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'winner'), 'committed')
        with self.assertRaisesRegex(AllocationError, 'another experiment'):
            self.coordinator.confirm_hold('h1', 'loser')
        # The winner's allocation is the only one.
        self.assertEqual(self.pools['bench'].held(), {'committed': 3})

    def test_confirm_unknown_hold_and_bad_arguments(self):
        with self.assertRaisesRegex(AllocationError, 'unknown hold'):
            self.coordinator.confirm_hold('ghost', 'exp')
        self._hold()
        with self.assertRaises(AllocationError):
            self.coordinator.confirm_hold('bad id!', 'exp')
        with self.assertRaises(AllocationError):
            self.coordinator.confirm_hold('h1', 'bad id!')
        with self.assertRaises(AllocationError):
            self.coordinator.confirm_hold('h1', 'exp', after_decision=42)

    def test_confirm_identity_with_existing_decision_rejected(self):
        self.assertEqual(
            self.coordinator.reserve('used-committed', P11), 'committed')
        self.coordinator.reserve('used-aborted', {'bench': 100, 'storage': 100})
        self._hold()
        with self.assertRaisesRegex(AllocationError, 'normal allocation record'):
            self.coordinator.confirm_hold('h1', 'used-committed')
        with self.assertRaisesRegex(AllocationError, 'normal allocation record'):
            self.coordinator.confirm_hold('h1', 'used-aborted')
        # The hold is still available for a genuinely fresh identity.
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'fresh-exp'), 'committed')

    def test_confirm_identity_that_consumed_voucher_rejected(self):
        self.coordinator.reserve('origin', P11)
        voucher = self.coordinator.cancel('origin')
        self.assertEqual(
            Pool(self.root / 'bench.sqlite').start_bench(
                'voucher-user', voucher), 'started')
        self._hold()
        with self.assertRaisesRegex(AllocationError, 'voucher'):
            self.coordinator.confirm_hold('h1', 'voucher-user')
        # A fresh identity on the same hold still wins.
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'fresh-exp'), 'committed')

    def test_confirm_sealed_identity_reports_retired(self):
        self.coordinator.seal_prefix('lab-')
        self._hold(hold_id='h-lab')
        with self.assertRaises(RetiredIdentity):
            self.coordinator.confirm_hold('h-lab', 'lab-approved')
        # The hold itself is unaffected and a non-sealed identity succeeds.
        self.assertEqual(
            self.coordinator.confirm_hold('h-lab', 'ok-approved'), 'committed')

    def test_expired_confirm_returns_expired_without_identity(self):
        self._hold()
        self.clock.value = self.deadline
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'late-exp'), 'expired')
        self.assertEqual(
            self.coordinator.confirm_hold('h1', 'late-exp'), 'expired')
        with sqlite3.connect(self.root / 'coordinator.sqlite') as conn:
            self.assertIsNone(
                conn.execute('SELECT 1 FROM decision WHERE id=?',
                             ('late-exp',)).fetchone())
            self.assertEqual(
                conn.execute('SELECT state FROM hold WHERE hold_id=?',
                             ('h1',)).fetchone()[0], 'expired')
        self.assertEqual(self.pools['bench'].held(), {})
        self.assertEqual(self.pools['storage'].held(), {})

    def test_expired_hold_frees_capacity_for_batch(self):
        # Exact acceptance arithmetic on 9/8 with the retained setup.
        self.coordinator.reserve('keep-exp', {'bench': 1, 'storage': 1})
        self.coordinator.reserve('vouch-origin', {'bench': 1, 'storage': 1})
        voucher = self.coordinator.cancel('vouch-origin')
        self.coordinator.recover()
        self._hold('hold-1')
        self._hold('hold-2')
        # Pre-expiry 1/2 is rejected.
        self.assertEqual(
            self.coordinator.reserve('before', {'bench': 1, 'storage': 2}),
            'aborted')
        # Confirm the first before the deadline.
        self.clock.value = self.deadline - 50
        self.assertEqual(
            self.coordinator.confirm_hold('hold-1', 'approved-a'), 'committed')
        # Advance to the common expiry and expire the second via confirm.
        self.clock.value = self.deadline
        self.assertEqual(
            self.coordinator.confirm_hold('hold-2', 'approved-b'), 'expired')
        roster = self.coordinator.admit_batch('batch-timed', [
            ('cand-4', [{'bench': 4, 'storage': 4}]),
            ('cand-2a', [{'bench': 2, 'storage': 2}]),
            ('cand-2b', [{'bench': 2, 'storage': 2}]),
        ])
        self.assertEqual([i for i, _p in roster], ['cand-2a', 'cand-2b'])
        self.assertEqual(sum(self.pools['bench'].held().values()), 9)
        self.assertEqual(sum(self.pools['storage'].held().values()), 8)
        # The retained voucher cannot reach the approved experiment but can
        # reach a fresh eligible identity via a bench-only Pool.
        bench_only = Pool(self.root / 'bench.sqlite')
        with self.assertRaises(AllocationError):
            bench_only.start_bench('approved-a', voucher)
        self.assertEqual(
            bench_only.start_bench('successor-c', voucher), 'started')

    def test_blocking_callback_does_not_hold_lock_or_undo_commit(self):
        self._hold()
        entered = threading.Event()
        release = threading.Event()

        def notify():
            entered.set()
            release.wait(timeout=10)

        worker = threading.Thread(
            target=self.coordinator.confirm_hold,
            args=('h1', 'approved-a'),
            kwargs={'after_decision': notify})
        worker.start()
        self.assertTrue(entered.wait(timeout=5))
        try:
            other, other_pools = build_system(self.root, self.clock, create=False)
            start = time.perf_counter()
            self.assertEqual(other.reserve('other-exp', P11), 'committed')
            self.assertLess(time.perf_counter() - start, 2.0)
            # The confirmation is already durable and visible.
            self.assertEqual(
                other.confirm_hold('h1', 'approved-a'), 'committed')
            self.assertEqual(sum(other_pools['bench'].held().values()), 4)
        finally:
            release.set()
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())

    def test_callback_exception_leaves_commit_durable(self):
        self._hold()

        def boom():
            raise RuntimeError('notifier blew up')

        with self.assertRaises(RuntimeError):
            self.coordinator.confirm_hold('h1', 'approved-a', after_decision=boom)
        calls = []
        self.assertEqual(
            self.coordinator.confirm_hold(
                'h1', 'approved-a', after_decision=lambda: calls.append(1)),
            'committed')
        self.assertEqual(calls, [])
        self.assertEqual(
            self.coordinator.reserve('approved-a', P33), 'committed')
        self.assertEqual(self.pools['bench'].held(), {'committed': 3})

    def test_concurrent_confirms_same_hold_different_identities_one_winner(self):
        self._hold()
        outcomes = {}
        errors = {}
        barrier = threading.Barrier(2, timeout=5)

        def confirm(key, identity):
            coord, _pools = build_system(self.root, self.clock, create=False)
            barrier.wait()
            try:
                outcomes[key] = coord.confirm_hold('h1', identity)
            except AllocationError as exc:
                errors[key] = str(exc)

        t1 = threading.Thread(target=confirm, args=('a', 'winner-a'))
        t2 = threading.Thread(target=confirm, args=('b', 'winner-b'))
        t1.start(); t2.start()
        t1.join(timeout=15); t2.join(timeout=15)
        self.assertFalse(t1.is_alive() or t2.is_alive())
        self.assertEqual(sorted(outcomes.values()), ['committed'])
        self.assertEqual(len(errors), 1, errors)
        self.assertEqual(self.pools['bench'].held(), {'committed': 3})
        self.assertEqual(self.pools['storage'].held(), {'committed': 3})

    def test_concurrent_confirms_same_hold_same_identity_both_committed(self):
        self._hold()
        results = []
        barrier = threading.Barrier(2, timeout=5)

        def confirm():
            coord, _pools = build_system(self.root, self.clock, create=False)
            barrier.wait()
            results.append(coord.confirm_hold('h1', 'same-winner'))

        threads = [threading.Thread(target=confirm) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
            self.assertFalse(t.is_alive())
        self.assertEqual(results, ['committed', 'committed'])
        self.assertEqual(self.pools['bench'].held(), {'committed': 3})

    def test_clock_is_shared_across_coordinator_instances(self):
        clock = MutableClock(5_000)
        root = Path(self.enterContext(TemporaryDirectory()))
        coord1, _ = build_system(root, clock)
        coord2, _ = build_system(root, clock, create=False)
        self.assertEqual(coord1.hold('h1', P11, deadline=6000), 'held')
        clock.value = 6000
        self.assertEqual(coord2.confirm_hold('h1', 'exp'), 'expired')

    def test_hold_and_confirmation_survive_reopen(self):
        self._hold()
        reopened, pools = build_system(self.root, self.clock, create=False)
        self.assertEqual(reopened.hold('h1', P33, deadline=self.deadline), 'held')
        self.assertEqual(reopened.confirm_hold('h1', 'approved-a'), 'committed')
        self.assertEqual(reopened.recover(), {})
        self.assertEqual(pools['storage'].held(), {'committed': 3})


class HoldBatchAndRolloverTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.clock = MutableClock(3_000_000_000)
        self.coordinator, self.pools = build_system(
            self.root, self.clock, bench_limit=10, storage_limit=10)

    def test_batch_optimizer_filters_active_holds_and_tiebreaks(self):
        # cap 5/5 with an active 3/3 hold leaves exactly 2/2 free.
        root = Path(self.enterContext(TemporaryDirectory()))
        coord, _pools = build_system(root, MutableClock(),
                                      bench_limit=5, storage_limit=5)
        self.assertEqual(
            coord.hold('h-reserve', P33, deadline=4_000_000_000), 'held')
        # 4/4 cannot fit behind the hold; 2/2 and 1/1 are both count-1
        # rosters, and the earlier candidate (two-a at 2/2) wins the tie.
        roster = coord.admit_batch('b1', [
            ('big', [{'bench': 4, 'storage': 4}]),
            ('two-a', [{'bench': 2, 'storage': 2}]),
            ('two-b', [P11]),
        ])
        self.assertEqual([i for i, _p in roster], ['two-a'])
        # The admitted 2/2 plus the hold's 3/3 fill both pools exactly.
        self.assertEqual(sum(_pools['bench'].held().values()), 2)

    def test_batch_two_small_when_hold_leaves_exactly_four(self):
        small_root = Path(self.enterContext(TemporaryDirectory()))
        clock = MutableClock(100)
        coord, _ = build_system(small_root, clock, bench_limit=9, storage_limit=8)
        coord.hold('h1', P33, deadline=clock.value + 1000)
        coord.hold('h2', P33, deadline=clock.value + 1000)
        # Ordinary setup occupancy 2 bench / 1 storage as in the acceptance.
        coord.reserve('keep', {'bench': 1, 'storage': 1})
        coord.reserve('origin', {'bench': 1, 'storage': 1})
        voucher = coord.cancel('origin')
        coord.recover()
        coord.confirm_hold('h1', 'approved-a')
        clock.value = clock.value + 1000  # reaches the holds' deadline
        coord.confirm_hold('h2', 'approved-b')  # expired
        roster = coord.admit_batch('b', [
            ('c4', [{'bench': 4, 'storage': 4}]),
            ('c2a', [{'bench': 2, 'storage': 2}]),
            ('c2b', [{'bench': 2, 'storage': 2}]),
        ])
        self.assertEqual([i for i, _p in roster], ['c2a', 'c2b'])
        self.assertIsInstance(voucher, str)

    def test_pre_rollover_hold_uses_original_and_post_uses_replacement(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        clock = MutableClock(10_000)
        coord, pools = build_system(root, clock, bench_limit=10, storage_limit=10)
        # Hold born on the original archival pool before rotation.
        self.assertEqual(
            coord.hold('old-hold', {'bench': 1, 'storage': 2},
                       deadline=clock.value + 100), 'held')
        replacement_path = root / 'storage-repl.sqlite'
        replacement = Pool.initialize(replacement_path, 10)
        coord.begin_storage_rollover(replacement)
        # Hold born on the replacement after rotation.
        self.assertEqual(
            coord.hold('new-hold', {'bench': 1, 'storage': 3},
                       deadline=clock.value + 100), 'held')
        self.assertEqual(coord.confirm_hold('old-hold', 'old-exp'), 'committed')
        self.assertEqual(coord.confirm_hold('new-hold', 'new-exp'), 'committed')
        self.assertEqual(coord.storage_site('old-exp'), 'original')
        self.assertEqual(coord.storage_site('new-exp'), 'replacement')
        self.assertEqual(pools['storage'].held(), {'committed': 2})
        self.assertEqual(Pool(replacement_path).held(), {'committed': 3})

    def test_move_storage_gate_counts_replacement_holds(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        clock = MutableClock(20_000)
        coord, pools = build_system(root, clock, bench_limit=10, storage_limit=10)
        # Existing original-born allocation carrying 4 storage units.
        self.assertEqual(
            coord.reserve('mover', {'bench': 1, 'storage': 4}), 'committed')
        # A pre-rollover hold reserves 5 on the ORIGINAL pool (different site
        # from the move destination and must not block the move).
        self.assertEqual(
            coord.hold('orig-hold', {'bench': 1, 'storage': 5},
                       deadline=clock.value + 500), 'held')
        repl_path = root / 'repl.sqlite'
        repl = Pool.initialize(repl_path, 10)
        coord.begin_storage_rollover(repl)
        # A post-rollover hold reserves 3 on the replacement: 4 (move) + 3 > 6?
        # Replacement capacity is 10 here, so first shrink via a dedicated
        # small replacement below instead; here the move fits regardless.
        self.assertEqual(
            coord.hold('repl-hold', {'bench': 1, 'storage': 3},
                       deadline=clock.value + 500), 'held')
        self.assertEqual(coord.move_storage('mover'), 'moved')
        self.assertEqual(Pool(repl_path).held(), {'committed': 4})
        # The original-site hold still binds the original pool.
        self.assertEqual(pools['storage'].held(), {'committed': 4})

    def test_move_storage_blocked_by_replacement_hold_then_succeeds_after_expiry(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        clock = MutableClock(20_000)
        coord, _pools = build_system(root, clock, bench_limit=10, storage_limit=10)
        self.assertEqual(
            coord.reserve('mover', {'bench': 1, 'storage': 4}), 'committed')
        repl_path = root / 'repl-small.sqlite'
        repl = Pool.initialize(repl_path, 6)  # only 6 storage units
        coord.begin_storage_rollover(repl)
        # Replacement-site hold of 3: the 4-unit move needs 4 + 3 = 7 > 6.
        self.assertEqual(
            coord.hold('repl-hold', {'bench': 1, 'storage': 3},
                       deadline=clock.value + 100), 'held')
        self.assertEqual(coord.move_storage('mover'), 'blocked')
        # Blocked move leaves no pending intent and no replacement row.
        with sqlite3.connect(coord.path) as conn:
            self.assertEqual(
                conn.execute('SELECT count(*) FROM storage_move').fetchone()[0], 0)
        self.assertEqual(Pool(repl_path).held(), {})
        # Expire the hold by advancing the shared clock; retry succeeds.
        clock.value += 100
        self.assertEqual(coord.move_storage('mover'), 'moved')
        self.assertEqual(Pool(repl_path).held(), {'committed': 4})
        # Repeated move is idempotent and never double-moves.
        self.assertEqual(coord.move_storage('mover'), 'moved')
        self.assertEqual(Pool(repl_path).held(), {'committed': 4})

    def test_confirm_killed_in_finish_window_recovers_once_and_cancels(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        clock_file = root / 'clock.txt'
        ha.write_clock(clock_file, ha.CLOCK_BASE)
        coordinator, pools = ha.open_system(root, clock_file, create=True)
        self.assertEqual(
            coordinator.hold('h-kill', P33, deadline=ha.CLOCK_BASE + 100),
            'held')
        proc = ha.run_worker('confirm-finish-block', root, clock_file,
                             'h-kill', 'kill-exp')
        try:
            self.assertEqual(ha.read_stdout_line(proc, 'AT-FINISH'), '')
            # The coordinator decision/hold are committed but pool commits are
            # still 'prepared' and done=0 while the worker is blocked.
            with sqlite3.connect(root / 'coordinator.sqlite') as conn:
                self.assertEqual(
                    conn.execute(
                        "SELECT state,done FROM decision WHERE id='kill-exp'"
                    ).fetchone(), ('committed', 0))
                self.assertEqual(
                    conn.execute(
                        'SELECT state,identity FROM hold WHERE hold_id=?',
                        ('h-kill',)).fetchone(),
                    ('committed', 'kill-exp'))
            self.assertEqual(Pool(root / 'bench.sqlite').held(),
                             {'prepared': 3})
            self.assertEqual(Pool(root / 'storage.sqlite').held(),
                             {'prepared': 3})
        finally:
            proc.kill()
            proc.wait(timeout=5)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
        self.assertLess(proc.returncode, 0)

        reopened, reopened_pools = ha.open_system(root, clock_file)
        self.assertEqual(reopened.recover(), {'kill-exp': 'committed'})
        self.assertEqual(reopened.recover(), {})
        self.assertEqual(Pool(root / 'bench.sqlite').held(), {'committed': 3})
        self.assertEqual(Pool(root / 'storage.sqlite').held(), {'committed': 3})
        self.assertEqual(
            reopened.confirm_hold('h-kill', 'kill-exp'), 'committed')
        self.assertEqual(
            reopened.reserve('kill-exp', P33), 'committed')
        voucher = reopened.cancel('kill-exp')
        self.assertTrue(voucher)
        self.assertEqual(reopened.recover(), {})
        self.assertEqual(Pool(root / 'bench.sqlite').held(), {'committed': 3})
        self.assertEqual(Pool(root / 'storage.sqlite').held(), {})

    def test_full_hold_acceptance_script(self):
        result = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'hold_acceptance.py')],
            cwd=str(PROJECT), capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('HOLD ACCEPTANCE PASSED', result.stdout)
        for line in result.stdout.splitlines():
            if 'batch admitted only' in line:
                elapsed_ms = float(line.split('in ')[1].split('ms')[0])
                self.assertLess(elapsed_ms / 1000.0, 2.0)
                break
        else:
            self.fail('timing line missing')


if __name__ == '__main__':
    unittest.main(verbosity=2)
