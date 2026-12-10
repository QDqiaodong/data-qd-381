"""Unit tests for sealing a cycle prefix and reclaiming its failed history."""
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import (  # noqa: E402
    AllocationError, Coordinator, Pool, RetiredIdentity,
)

P11 = {'bench': 1, 'storage': 1}
BIG = {'bench': 7, 'storage': 7}
FULL = {'bench': 6, 'storage': 6}


def open_system(root: Path, limits=(6, 6), create=True):
    if create:
        pools = {
            'bench': Pool.initialize(root / 'bench.sqlite', limits[0]),
            'storage': Pool.initialize(root / 'storage.sqlite', limits[1]),
        }
    else:
        pools = {
            'bench': Pool(root / 'bench.sqlite'),
            'storage': Pool(root / 'storage.sqlite'),
        }
    return Coordinator(root / 'coordinator.sqlite', pools), pools


def db_rows(root: Path, table: str, db: str = 'coordinator.sqlite'):
    with closing(sqlite3.connect(root / db)) as conn:
        return conn.execute(f'SELECT * FROM {table}').fetchall()


def directory_size(root: Path):
    return sum(path.stat().st_size for path in root.iterdir() if path.is_file())


class SealTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.coordinator, self.pools = open_system(self.root)
        self.bench = self.pools['bench']
        self.storage = self.pools['storage']

    def assert_retired(self, call, *args, **kwargs):
        with self.assertRaises(RetiredIdentity):
            call(*args, **kwargs)

    def assert_allocation_error(self, call, *args, **kwargs):
        with self.assertRaises(AllocationError):
            call(*args, **kwargs)

    # ------------------------------------------------------------------
    # Sealing validation and permanence
    # ------------------------------------------------------------------

    def test_prefix_validation(self):
        bad_examples = ('', '-', 'a', 'spring', 'spring--', 'spr ing-',
                        'spr!ng-', 'spr.ng-', 'é-', 'x' * 33 + '-',
                        'x' * 32, '-spring', None, 7, b'spring-', ['spring-'])
        for bad in bad_examples:
            self.assert_allocation_error(self.coordinator.seal_prefix, bad)
        self.assertEqual(db_rows(self.root, 'sealed_prefix'), [])
        for good in ('a-', 'A-', '0-', '_x-', 'Mixed-', 'z' * 32 + '-'):
            self.assertIsNone(self.coordinator.seal_prefix(good))

    def test_at_most_128_prefixes(self):
        for index in range(128):
            self.assertIsNone(
                self.coordinator.seal_prefix(f'p{index:03d}-'))
        self.assert_allocation_error(self.coordinator.seal_prefix, 'extra-')
        # A repeat of one of the 128 is still a no-op, not an error.
        self.assertIsNone(self.coordinator.seal_prefix('p000-'))
        self.assertEqual(len(db_rows(self.root, 'sealed_prefix')), 128)

    def test_repeat_seal_is_a_no_op(self):
        self.assertIsNone(self.coordinator.seal_prefix('spring-'))
        self.assertIsNone(self.coordinator.seal_prefix('spring-'))
        self.assertEqual(db_rows(self.root, 'sealed_prefix'), [('spring-',)])

    def test_seal_survives_reopen(self):
        self.coordinator.seal_prefix('spring-')
        reopened, _pools = open_system(self.root, create=False)
        self.assert_retired(reopened.reserve, 'spring-late', P11)

    # ------------------------------------------------------------------
    # Retirement of new work
    # ------------------------------------------------------------------

    def test_matching_reserve_is_retired_without_records(self):
        self.coordinator.seal_prefix('spring-')
        before = (self.bench.held(), self.storage.held())
        self.assert_retired(self.coordinator.reserve, 'spring-new', P11)
        self.assertEqual((self.bench.held(), self.storage.held()), before)
        self.assertFalse([row for row in db_rows(self.root, 'decision')
                          if row[0] == 'spring-new'])
        # Case-sensitive and exact-prefix: near-misses allocate normally.
        self.assertEqual(
            self.coordinator.reserve('Spring-new', P11), 'committed')
        self.assertEqual(self.coordinator.reserve('springy', FULL), 'aborted')

    def test_matching_batch_id_and_candidates_are_retired(self):
        self.coordinator.seal_prefix('spring-')
        self.assert_retired(
            self.coordinator.admit_batch, 'spring-batch', [('clean', [P11])])
        self.assert_retired(
            self.coordinator.admit_batch, 'other-batch', [('spring-exp', [P11])])
        self.assertEqual(db_rows(self.root, 'batch'), [])
        self.assertEqual(db_rows(self.root, 'batch_member'), [])
        # Neither identity was consumed by the refused submissions.
        self.assertEqual(
            self.coordinator.admit_batch('clean-batch', [('clean', [P11])]),
            [('clean', P11)])

    # ------------------------------------------------------------------
    # Confirmed work stays fully usable
    # ------------------------------------------------------------------

    def test_confirmed_allocation_replays_and_cancels(self):
        self.assertEqual(self.coordinator.reserve('spring-keep', P11),
                         'committed')
        self.coordinator.seal_prefix('spring-')
        self.assertEqual(self.coordinator.reserve('spring-keep', P11),
                         'committed')
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('spring-keep', FULL)
        voucher = self.coordinator.cancel('spring-keep')
        self.assertTrue(voucher)
        self.assertEqual(self.coordinator.cancel('spring-keep'), voucher)
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.storage.held(), {})
        self.assertEqual(self.bench.held(), {'committed': 1})

    def test_frozen_failed_receipt_still_replays(self):
        self.assertEqual(self.coordinator.reserve(
            'spring-dead', {'bench': 7, 'storage': 7}), 'aborted')
        self.coordinator.seal_prefix('spring-')
        self.assertEqual(self.coordinator.reserve(
            'spring-dead', {'bench': 7, 'storage': 7}), 'aborted')
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('spring-dead', P11)

    def test_frozen_batches_replay_including_non_matching(self):
        # An empty batch under the prefix, plus a non-matching confirmed
        # batch whose candidate carries the prefix.
        self.assertEqual(
            self.coordinator.admit_batch('spring-empty',
                                         [('spring-huge', [BIG])]), [])
        self.assertEqual(
            self.coordinator.admit_batch('other-roster',
                                         [('spring-later', [P11])]),
            [('spring-later', P11)])
        self.coordinator.seal_prefix('spring-')
        self.assertEqual(
            self.coordinator.admit_batch('spring-empty',
                                         [('spring-huge', [BIG])]), [])
        self.assertEqual(
            self.coordinator.admit_batch('other-roster',
                                         [('spring-later', [P11])]),
            [('spring-later', P11)])
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('spring-empty',
                                         [('spring-huge', [P11])])

    def test_sealed_batch_candidate_cannot_be_reused_elsewhere(self):
        self.assertEqual(
            self.coordinator.admit_batch('other-roster',
                                         [('spring-later', [P11])]),
            [('spring-later', P11)])
        self.coordinator.seal_prefix('spring-')
        # Its frozen roster replays, but a different batch may not take it.
        self.assert_retired(
            self.coordinator.admit_batch, 'third-batch',
            [('spring-later', [P11])])

    def test_cancel_and_handoff_use_the_original_service(self):
        self.assertEqual(self.coordinator.reserve('orig', {'bench': 2,
                                                           'storage': 2}),
                         'committed')
        voucher = self.coordinator.cancel('orig')
        self.coordinator.seal_prefix('spring-')
        # An unsealed successor can still use the old voucher.
        self.assertEqual(self.bench.start_bench('next-exp', voucher), 'started')
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.storage.held(), {})

    def test_start_bench_retires_sealed_recipients_bench_only(self):
        self.assertEqual(self.coordinator.reserve('orig', P11), 'committed')
        voucher = self.coordinator.cancel('orig')
        self.coordinator.seal_prefix('spring-')
        with self.assertRaises(RetiredIdentity):
            self.bench.start_bench('spring-next', voucher)
        with closing(sqlite3.connect(self.root / 'bench.sqlite')) as conn:
            self.assertEqual(conn.execute(
                'SELECT state,recipient FROM voucher').fetchone(),
                ('issued', None))
        self.assertEqual(self.bench.start_bench('next-exp', voucher), 'started')

        # A second slip proves the rule through a bench-only connection set.
        self.assertEqual(self.coordinator.reserve('orig2', P11), 'committed')
        slip2 = self.coordinator.cancel('orig2')
        reopened = Pool(self.root / 'bench.sqlite')
        self.assert_retired(reopened.start_bench, 'spring-next2', slip2)
        self.assertEqual(reopened.start_bench('next-exp2', slip2), 'started')

    # ------------------------------------------------------------------
    # Reclaim
    # ------------------------------------------------------------------

    def _seed_failed_history(self, count=40):
        for index in range(count):
            self.assertEqual(self.coordinator.reserve(
                f'spring-dead-{index:03d}', BIG), 'aborted')
        for index in range(count):
            self.assertEqual(self.coordinator.admit_batch(
                f'spring-empty-{index:03d}',
                [(f'spring-cand-{index:03d}', [BIG])]), [])

    def test_reclaim_rejects_unsealed_or_invalid_prefixes(self):
        self.assert_allocation_error(self.coordinator.reclaim_prefix, 'nope-')
        self.assert_allocation_error(self.coordinator.reclaim_prefix,
                                     'bad prefix')

    def test_reclaim_only_erases_the_sealed_prefix(self):
        self._seed_failed_history()
        self.assertEqual(self.coordinator.reserve('reclaimed-holder',
                                                  {'bench': 2, 'storage': 2}),
                         'committed')
        self.assertEqual(self.coordinator.reserve('orig', P11), 'committed')
        voucher = self.coordinator.cancel('orig')
        self.assertEqual(
            self.coordinator.admit_batch('other-load',
                                         [('other-one', [BIG])]), [])
        self.assertEqual(self.coordinator.reserve('other-dead', BIG), 'aborted')
        self.coordinator.seal_prefix('spring-')
        self.assertIsNone(self.coordinator.reclaim_prefix('spring-'))

        self.assertFalse([row for row in db_rows(self.root, 'decision')
                          if row[0].startswith('spring-dead')])
        self.assertEqual([row[0] for row in db_rows(self.root, 'batch')],
                         ['other-load'])
        # Other prefixes keep their failed receipts and frozen rosters.
        self.assertIn('other-dead',
                      [row[0] for row in db_rows(self.root, 'decision')])
        self.assertEqual(self.coordinator.reserve('other-dead', BIG), 'aborted')
        # Confirmed occupancy and the voucher are preserved.
        self.assertEqual(self.coordinator.reserve('orig', P11), 'committed')
        self.assertEqual(self.coordinator.cancel('orig'), voucher)
        self.assertEqual(self.bench.held(), {'committed': 3})
        self.assertEqual(self.bench.start_bench('succ', voucher), 'started')
        for name in ('bench.sqlite', 'storage.sqlite'):
            ids = {row[0] for row in db_rows(self.root, 'allocation', name)}
            self.assertFalse({identity for identity in ids
                              if identity.startswith('spring-dead')}, ids)
            self.assertIn('reclaimed-holder', ids)

    def test_reclaim_is_repeatable_and_notifies_while_incomplete(self):
        self._seed_failed_history()
        self.coordinator.seal_prefix('spring-')
        calls = []
        self.assertIsNone(self.coordinator.reclaim_prefix(
            'spring-', on_progress=lambda: calls.append(1)))
        self.assertGreaterEqual(len(calls), 1)
        self.assertIsNone(self.coordinator.reclaim_prefix('spring-'))

    def test_blocked_progress_does_not_stall_fresh_allocation(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        coordinator, pools = open_system(root, limits=(64, 64))
        for index in range(8):
            self.assertEqual(coordinator.reserve(
                f'spring-dead-{index}', {'bench': 65, 'storage': 65}), 'aborted')
        self.assertEqual(coordinator.reserve(
            'legacy-holder', {'bench': 1, 'storage': 1}), 'committed')
        self.assertEqual(coordinator.reserve(
            'legacy-fail', {'bench': 65, 'storage': 65}), 'aborted')
        coordinator.seal_prefix('spring-')
        entered = threading.Event()
        release = threading.Event()

        def notify():
            entered.set()
            release.wait(timeout=10)

        worker = threading.Thread(target=coordinator.reclaim_prefix,
                                  args=('spring-',),
                                  kwargs={'on_progress': notify})
        worker.start()
        try:
            self.assertTrue(entered.wait(timeout=5))
            caller, caller_pools = open_system(root, create=False)
            started = time.perf_counter()
            outcomes = [caller.reserve(f'fresh-{index}',
                                       {'bench': 1, 'storage': 1})
                        for index in range(8)]
            elapsed = time.perf_counter() - started
            self.assertLess(elapsed, 2.0)
            self.assertEqual(outcomes, ['committed'] * 8)
            self.assertEqual(caller_pools['bench'].held(), {'committed': 9})
        finally:
            release.set()
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())
        # Nothing outside the sealed prefix was erased or duplicated.
        self.assertEqual(coordinator.reserve('legacy-fail',
                                             {'bench': 65, 'storage': 65}),
                         'aborted')

    def test_killed_reclaim_resumes_on_retry(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        coordinator, pools = open_system(root)
        self.assertEqual(coordinator.reserve('spring-keep', P11), 'committed')
        voucher = coordinator.cancel('spring-keep')
        for index in range(60):
            self.assertEqual(coordinator.reserve(
                f'spring-dead-{index:03d}', BIG), 'aborted')
            self.assertEqual(coordinator.admit_batch(
                f'spring-empty-{index:03d}',
                [(f'spring-cand-{index:03d}', [BIG])]), [])
        coordinator.seal_prefix('spring-')
        # The worker is killed inside a blocked progress notification.
        proc = subprocess.Popen(
            [sys.executable, '-B', str(PROJECT / 'seal_worker.py'), str(root)],
            cwd=str(PROJECT), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True)
        try:
            self.assertEqual(proc.stdout.readline().strip(), 'CALLBACK',
                             proc.stderr)
        finally:
            proc.kill()
            proc.wait(timeout=5)
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
        self.assertLess(proc.returncode, 0)

        coordinator, pools = open_system(root, create=False)
        # Sealing, replay and the cancel service survive the kill.
        self.assertEqual(coordinator.reserve('spring-keep', P11), 'committed')
        self.assertEqual(coordinator.cancel('spring-keep'), voucher)
        self.assert_retired(coordinator.reserve, 'spring-late', P11)
        # A retry finishes the reclaimed prefix.
        self.assertIsNone(coordinator.reclaim_prefix('spring-'))
        self.assertFalse([row for row in db_rows(root, 'decision')
                          if row[0].startswith('spring-dead')])
        self.assertEqual(db_rows(root, 'batch'), [])
        for name in ('bench.sqlite', 'storage.sqlite'):
            ids = {row[0] for row in db_rows(root, 'allocation', name)}
            self.assertFalse({identity for identity in ids
                              if identity.startswith('spring-dead')}, ids)
        self.assertEqual(coordinator.recover(), {})

    # ------------------------------------------------------------------
    # Size and throughput boundary
    # ------------------------------------------------------------------

    def test_reclaim_brings_the_directory_under_two_mib(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        coordinator, pools = open_system(root, limits=(64, 64))
        self.assertEqual(coordinator.reserve('spring-keep', {'bench': 2,
                                                             'storage': 3}),
                         'committed')
        voucher = coordinator.cancel('spring-keep')
        for index in range(2048):
            self.assertEqual(coordinator.reserve(
                f'spring-dead-{index:05d}', {'bench': 64, 'storage': 64}),
                'aborted')
        long_plans = [{'bench': 10 ** 6 - offset, 'storage': 10 ** 6 - offset}
                      for offset in range(3)]
        for index in range(2048):
            candidates = [(f'spring-cand-{index:05d}-{member:02d}', long_plans)
                          for member in range(12)]
            coordinator.admit_batch(f'spring-empty-{index:05d}', candidates)
        self.assertGreater(directory_size(root), 2 << 20)
        coordinator.seal_prefix('spring-')
        started = time.perf_counter()
        for index in range(8):
            self.assertEqual(coordinator.reserve(f'new-{index}', P11),
                             'committed')
        self.assertLess(time.perf_counter() - started, 2.0)
        coordinator.reclaim_prefix('spring-')
        self.assertLess(directory_size(root), 2 << 20)
        self.assertEqual(pools['bench'].held(), {'committed': 10})
        self.assertEqual(pools['storage'].held(), {'committed': 11})
        # Kept records survive compaction unchanged.
        self.assertEqual(coordinator.reserve('spring-keep', {'bench': 2,
                                                             'storage': 3}),
                         'committed')
        self.assertEqual(coordinator.cancel('spring-keep'), voucher)
        self.assert_retired(coordinator.reserve, 'spring-late', P11)
        # A different prefix still reports a plain capacity abort.
        self.assertEqual(coordinator.reserve('other-reject', {'bench': 64,
                                                              'storage': 64}),
                         'aborted')


if __name__ == '__main__':
    unittest.main(verbosity=2)
