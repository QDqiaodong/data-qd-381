"""Tests for cancelling a committed two-pool allocation and bench handoff."""
import os
import sqlite3
import threading
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from capacity import AllocationError, Coordinator, Pool
from scenario import PLAN, open_system, suspended


def deny_files(path: Path, mode: int) -> None:
    for victim in path.parent.glob(path.name + '*'):
        os.chmod(victim, mode)


def restore_files(path: Path, mode: int = 0o644) -> None:
    for victim in path.parent.glob(path.name + '*'):
        os.chmod(victim, mode)


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.coordinator, self.pools = open_system(self.root, create=True)
        self.bench = self.pools['bench']
        self.storage = self.pools['storage']

    def test_cancel_returns_stable_voucher_and_replays(self):
        self.assertEqual(self.coordinator.reserve('orig', {'bench': 4, 'storage': 3}),
                         'committed')
        voucher = self.coordinator.cancel('orig')
        self.assertIsInstance(voucher, str)
        self.assertTrue(voucher)
        # Cancellation does not silently move capacity before recovery.
        self.assertEqual(self.bench.held(), {'committed': 4})
        self.assertEqual(self.storage.held(), {'committed': 3})
        # Same allocation cancelled again returns the exact same slip.
        self.assertEqual(self.coordinator.cancel('orig'), voucher)

    def test_vouchers_are_unique_per_cancellation(self):
        self.assertEqual(self.coordinator.reserve('first', {'bench': 2, 'storage': 2}),
                         'committed')
        self.assertEqual(self.coordinator.reserve('second', {'bench': 2, 'storage': 2}),
                         'committed')
        v1 = self.coordinator.cancel('first')
        v2 = self.coordinator.cancel('second')
        self.assertNotEqual(v1, v2)
        self.assertTrue(v1 and v2)

    def test_cancel_unknown_or_unfinished_identity_rejected(self):
        with self.assertRaises(AllocationError):
            self.coordinator.cancel('ghost')
        with self.assertRaises(AllocationError):
            self.coordinator.cancel('bad identity!')

    def test_cancel_rejected_for_capacity_rejected_allocation(self):
        self.assertEqual(self.coordinator.reserve('first', PLAN), 'committed')
        self.assertEqual(self.coordinator.reserve('rejected', PLAN), 'aborted')
        with self.assertRaises(AllocationError):
            self.coordinator.cancel('rejected')
        # The rejected identity remains an ordinary aborted registry row.
        self.assertEqual(self.pools['bench'].held(), {'committed': 2})

    def test_cancel_rejected_while_decision_still_pending(self):
        with suspended(self.root, 'prepared') as child:
            self.assertEqual(self.pools['bench'].held(), {'prepared': 2})
            self.assertEqual(self.pools['storage'].held(), {})
        self.assertEqual(child.wait(timeout=4), -9)
        coordinator, _ = open_system(self.root)
        with self.assertRaises(AllocationError):
            coordinator.cancel('trial')
        self.assertEqual(coordinator.recover(), {'trial': 'aborted'})
        with self.assertRaises(AllocationError):
            coordinator.cancel('trial')

    def test_cancel_rejected_before_pool_commits_are_completed(self):
        with suspended(self.root, 'committed') as child:
            self.assertEqual(self.pools['bench'].held(), {'prepared': 2})
            self.assertEqual(self.pools['storage'].held(), {'prepared': 3})
        self.assertEqual(child.wait(timeout=4), -9)
        coordinator, pools = open_system(self.root)
        # Durable decision is committed but done=0: submission incomplete.
        with self.assertRaises(AllocationError):
            coordinator.cancel('trial')
        self.assertEqual(coordinator.recover(), {'trial': 'committed'})
        self.assertEqual(pools['bench'].held(), {'committed': 2})
        self.assertEqual(pools['storage'].held(), {'committed': 3})
        # Once recovery completes the two-pool commit, cancellation is valid.
        voucher = coordinator.cancel('trial')
        self.assertTrue(voucher)
        self.assertEqual(coordinator.cancel('trial'), voucher)
        self.assertEqual(coordinator.recover(), {})
        self.assertEqual(pools['storage'].held(), {})
        self.assertEqual(pools['bench'].held(), {'committed': 2})
        self.assertEqual(Pool(self.root / 'bench.sqlite').start_bench('successor', voucher),
                         'started')

    def test_reserve_history_and_plan_immutability_survive_cancel(self):
        self.assertEqual(self.coordinator.reserve('orig', {'bench': 4, 'storage': 3}),
                         'committed')
        voucher = self.coordinator.cancel('orig')
        self.assertTrue(voucher)
        # Original reserve replay still reports the historical committed state.
        self.assertEqual(self.coordinator.reserve('orig', {'bench': 4, 'storage': 3}),
                         'committed')
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('orig', {'bench': 1, 'storage': 1})
        # Repeated cancel still yields the same slip.
        self.assertEqual(self.coordinator.cancel('orig'), voucher)

    def test_storage_unwritable_does_not_block_cancel(self):
        self.assertEqual(self.coordinator.reserve('orig', {'bench': 4, 'storage': 3}),
                         'committed')
        storage_path = self.root / 'storage.sqlite'
        # Deterministic version: the cancel path must not even reach the
        # storage pool object.
        self.coordinator.pools['storage'] = None  # type: ignore[assignment]
        voucher = self.coordinator.cancel('orig')
        self.assertTrue(voucher)
        self.coordinator.pools['storage'] = self.storage
        # Permission-based version as well, where the filesystem enforces it.
        deny_files(storage_path, 0o444)
        try:
            probe = Path(storage_path)
            enforced = False
            try:
                fd = os.open(probe, os.O_RDWR)
            except OSError:
                enforced = True
            else:
                os.close(fd)
            if enforced:
                # A second cancellation replay must also stay fast and never
                # write storage.
                self.assertEqual(self.coordinator.cancel('orig'), voucher)
        finally:
            restore_files(storage_path)
        # Recovery completes the deferred archival return exactly once.
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.storage.held(), {})
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.storage.held(), {})

    def test_start_bench_rejects_forged_altered_and_foreign_slips(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        with self.assertRaises(AllocationError):
            self.bench.start_bench('winner', 'vch-this-token-was-never-issued')
        altered = voucher[:-1] + ('A' if voucher[-1] != 'A' else 'B')
        with self.assertRaises(AllocationError):
            self.bench.start_bench('winner', altered)
        # No occupancy or voucher state changed by the failures.
        self.assertEqual(self.bench.held(), {'committed': 4})
        with closing(sqlite3.connect(self.root / 'bench.sqlite')) as conn:
            self.assertEqual(conn.execute('SELECT state,recipient FROM voucher').fetchone(),
                             ('issued', None))

    def test_start_bench_happy_path_idempotent_and_one_time(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        self.assertEqual(self.bench.start_bench('winner', voucher), 'started')
        # Exact same experiment + slip replay is idempotent after reopen.
        fresh_bench = Pool(self.root / 'bench.sqlite')
        self.assertEqual(fresh_bench.start_bench('winner', voucher), 'started')
        # A different experiment cannot consume the same slip.
        with self.assertRaises(AllocationError):
            fresh_bench.start_bench('loser', voucher)
        # The batch stays exactly 4 units and is not double counted.
        self.assertEqual(fresh_bench.held(), {'committed': 4})
        with closing(sqlite3.connect(self.root / 'bench.sqlite')) as conn:
            self.assertEqual(conn.execute(
                'SELECT state,recipient,units FROM voucher WHERE token=?',
                (voucher,)).fetchone(), ('used', 'winner', 4))

    def test_same_experiment_cannot_switch_voucher(self):
        big_root = Path(self.enterContext(TemporaryDirectory()))
        pools = {'bench': Pool.initialize(big_root / 'bench.sqlite', 10),
                 'storage': Pool.initialize(big_root / 'storage.sqlite', 10)}
        coordinator = Coordinator(big_root / 'coordinator.sqlite', pools)
        coordinator.reserve('first', {'bench': 2, 'storage': 2})
        coordinator.reserve('second', {'bench': 2, 'storage': 2})
        v1 = coordinator.cancel('first')
        v2 = coordinator.cancel('second')
        bench = pools['bench']
        self.assertEqual(bench.start_bench('winner', v1), 'started')
        with self.assertRaises(AllocationError):
            bench.start_bench('winner', v2)
        # The second slip is still usable by its own new experiment.
        self.assertEqual(bench.start_bench('winner2', v2), 'started')
        self.assertEqual(bench.held(), {'committed': 4})

    def test_start_bench_rejects_registered_ordinary_identity(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        # 'normal' is a registered ordinary allocation identity in bench.
        self.assertEqual(self.coordinator.reserve('normal', {'bench': 1, 'storage': 1}),
                         'committed')
        with self.assertRaises(AllocationError):
            self.bench.start_bench('normal', voucher)
        # The original origin identity is itself a registered allocation.
        with self.assertRaises(AllocationError):
            self.bench.start_bench('orig', voucher)
        self.assertEqual(self.bench.held(), {'committed': 5})

    def test_contending_experiments_exactly_one_wins(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        outcomes = {}
        barrier = threading.Barrier(2, timeout=5)

        def claim(identity):
            barrier.wait()
            try:
                outcomes[identity] = self.bench.start_bench(identity, voucher)
            except AllocationError as exc:
                outcomes[identity] = exc

        threads = [threading.Thread(target=claim, args=('alpha',)),
                   threading.Thread(target=claim, args=('beta',))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive())
        started = [k for k, v in outcomes.items() if v == 'started']
        rejected = [k for k, v in outcomes.items() if isinstance(v, AllocationError)]
        self.assertEqual(len(started), 1, outcomes)
        self.assertEqual(len(rejected), 1, outcomes)
        winner = started[0]
        self.assertEqual(self.bench.held(), {'committed': 4})
        # Winning identity replay succeeds through a reopened pool.
        self.assertEqual(Pool(self.root / 'bench.sqlite').start_bench(winner, voucher),
                         'started')

    def test_released_identity_cannot_reserve_even_same_quantity(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        self.bench.start_bench('winner', voucher)
        before_bench = self.bench.held()
        before_storage = self.storage.held()
        with self.assertRaises(AllocationError):
            self.coordinator.reserve('winner', {'bench': 4, 'storage': 1})
        with self.assertRaises(AllocationError):
            self.coordinator.reserve('winner', {'bench': 1, 'storage': 1})
        # Nothing was written: no decision row and occupancy unchanged.
        self.assertEqual(self.bench.held(), before_bench)
        self.assertEqual(self.storage.held(), before_storage)
        with closing(sqlite3.connect(self.root / 'coordinator.sqlite')) as conn:
            self.assertEqual(
                conn.execute("SELECT count(*) FROM decision WHERE id='winner'").fetchone()[0],
                0)

    def test_unused_voucher_still_holds_bench_capacity(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        self.assertTrue(voucher)
        # Only one bench unit remains; the slip's four units are not reusable.
        self.assertEqual(
            self.coordinator.reserve('extra', {'bench': 1, 'storage': 2}), 'committed')
        # Two more bench units cannot fit while the voucher batch is held.
        self.assertEqual(
            self.coordinator.reserve('over', {'bench': 2, 'storage': 1}), 'aborted')
        self.assertEqual(self.bench.held(), {'committed': 5})
        self.assertEqual(self.storage.held(), {'committed': 5})
        # Storage release happens on recover; the later extra occupancy survives.
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.storage.held(), {'committed': 2})
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.storage.held(), {'committed': 2})
        # The unused voucher can still be claimed and still counts the same 4.
        self.assertEqual(self.bench.start_bench('successor', voucher), 'started')
        self.assertEqual(self.bench.held(), {'committed': 5})

    def test_handoff_survives_reopen_and_other_databases_denied(self):
        self.coordinator.reserve('orig', {'bench': 4, 'storage': 3})
        voucher = self.coordinator.cancel('orig')
        self.bench.start_bench('winner', voucher)
        # Deny coordinator and storage at the filesystem level; a brand new
        # bench pool must still validate and replay the handoff.
        deny_files(self.root / 'coordinator.sqlite', 0o000)
        deny_files(self.root / 'storage.sqlite', 0o000)
        try:
            reopened = Pool(self.root / 'bench.sqlite')
            self.assertEqual(reopened.start_bench('winner', voucher), 'started')
            with self.assertRaises(AllocationError):
                reopened.start_bench('intruder', voucher + 'x')
            self.assertEqual(reopened.held(), {'committed': 4})
        finally:
            restore_files(self.root / 'coordinator.sqlite')
            restore_files(self.root / 'storage.sqlite')
        # Coordinator recovery still completes after permissions are restored.
        coordinator, pools = open_system(self.root)
        self.assertEqual(coordinator.recover(), {})
        self.assertEqual(pools['storage'].held(), {})

    def test_full_acceptance_style_sequence(self):
        # Mirrors the supplied 验收 on two capacity-5 pools, in-process.
        self.assertEqual(self.coordinator.reserve('orig-exp', {'bench': 4, 'storage': 3}),
                         'committed')
        deny_files(self.root / 'storage.sqlite', 0o444)
        try:
            voucher = self.coordinator.cancel('orig-exp')
        finally:
            restore_files(self.root / 'storage.sqlite')
        self.assertTrue(voucher)
        self.bench.start_bench('next-alpha', voucher)
        self.assertEqual(self.bench.held(), {'committed': 4})

        coordinator, pools = open_system(self.root)
        self.assertEqual(coordinator.recover(), {})
        self.assertEqual(pools['storage'].held(), {})
        with self.assertRaises(AllocationError):
            coordinator.reserve('next-alpha', {'bench': 4, 'storage': 1})
        self.assertEqual(pools['bench'].held(), {'committed': 4})
        self.assertEqual(pools['storage'].held(), {})

        self.assertEqual(coordinator.reserve('other-exp', {'bench': 1, 'storage': 5}),
                         'committed')
        self.assertEqual(pools['bench'].held(), {'committed': 5})
        self.assertEqual(pools['storage'].held(), {'committed': 5})

        self.assertEqual(coordinator.cancel('orig-exp'), voucher)
        self.assertEqual(coordinator.recover(), {})
        self.assertEqual(Pool(self.root / 'bench.sqlite').start_bench('next-alpha', voucher),
                         'started')
        self.assertEqual(pools['bench'].held(), {'committed': 5})
        self.assertEqual(pools['storage'].held(), {'committed': 5})


if __name__ == '__main__':
    unittest.main(verbosity=2)
