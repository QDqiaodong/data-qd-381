"""Tests for atomic batch admission: optimization, idempotency, conflicts,
recovery windows, and cross-process behavior.
"""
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
    AllocationError, Coordinator, Pool, optimize_batch,
    validate_batch_candidates,
)
import batch_acceptance as ba  # noqa: E402

P11 = {'bench': 1, 'storage': 1}
P66 = {'bench': 6, 'storage': 6}
FLEX_PLANS = [{'bench': 6, 'storage': 6}, {'bench': 2, 'storage': 3}]
HEADLINE = [
    ('large', [P66]),
    ('flex', FLEX_PLANS),
    ('small', [{'bench': 3, 'storage': 2}]),
]
EXPECTED = [('flex', {'bench': 2, 'storage': 3}),
            ('small', {'bench': 3, 'storage': 2})]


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


def batch_rows(root: Path, table: str):
    import sqlite3
    with sqlite3.connect(root / 'coordinator.sqlite') as conn:
        return conn.execute(f'SELECT * FROM {table}').fetchall()


class BatchAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.coordinator, self.pools = open_system(self.root)
        self.bench = self.pools['bench']
        self.storage = self.pools['storage']

    # ------------------------------------------------------------------
    # Headline scenario and optimization tie-breaks
    # ------------------------------------------------------------------

    def test_headline_selects_flex_second_plan_and_small(self):
        notified = []
        result = self.coordinator.admit_batch(
            'batch-1', HEADLINE, after_decision=lambda roster: notified.append(roster))
        self.assertEqual(result, EXPECTED)
        self.assertEqual(notified, [EXPECTED])
        # Returned roster is in candidate input order (flex before small).
        self.assertEqual([identity for identity, _plan in result], ['flex', 'small'])
        self.assertEqual(self.bench.held(), {'committed': 5})
        self.assertEqual(self.storage.held(), {'committed': 5})

    def test_max_count_then_earlier_candidate_roster(self):
        candidates = [('a', [P11]), ('b', [P11]), ('c', [P11])]
        coordinator, _pools = open_system(
            Path(self.enterContext(TemporaryDirectory())), limits=(2, 2))
        result = coordinator.admit_batch('b', candidates)
        self.assertEqual(result, [('a', P11), ('b', P11)])

    def test_same_roster_prefers_each_candidates_earlier_plan(self):
        candidates = [
            ('a', [{'bench': 5, 'storage': 1}, {'bench': 1, 'storage': 5}]),
            ('b', [P11]),
        ]
        result = self.coordinator.admit_batch('b', candidates)
        # Both plan choices for a fit alongside b under 6/6; plan 0 wins even
        # though plan 1 consumes less bench.
        self.assertEqual(result, [('a', {'bench': 5, 'storage': 1}), ('b', P11)])

    def test_count_maximum_dominates_earlier_large_candidate(self):
        candidates = [
            ('big', [{'bench': 4, 'storage': 4}]),
            ('x', [{'bench': 2, 'storage': 2}]),
            ('y', [{'bench': 2, 'storage': 2}]),
        ]
        coordinator, pools = open_system(
            Path(self.enterContext(TemporaryDirectory())), limits=(4, 4))
        result = coordinator.admit_batch('b', candidates)
        self.assertEqual([identity for identity, _ in result], ['x', 'y'])
        self.assertEqual(sum(pools['bench'].held().values()), 4)
        self.assertEqual(sum(pools['storage'].held().values()), 4)

    def test_roster_tie_break_dominates_plan_index_preference(self):
        # Candidate 0 has plan0 that only fits with later candidate 2, and
        # plan1 that fits with earlier candidate 1.  Roster lexicographic
        # preference keeps candidate 1 (earlier membership) even though the
        # chosen plan index for candidate 0 is larger.
        candidates = [
            ('a', [{'bench': 3, 'storage': 3}, {'bench': 1, 'storage': 1}]),
            ('b', [{'bench': 3, 'storage': 3}]),
            ('c', [{'bench': 3, 'storage': 3}]),
        ]
        coordinator, _pools = open_system(
            Path(self.enterContext(TemporaryDirectory())), limits=(4, 4))
        result = coordinator.admit_batch('b', candidates)
        self.assertEqual([identity for identity, _ in result], ['a', 'b'])
        # a uses its plan1 (1/1) so a+b = 4/4.
        self.assertEqual(result[0][1], {'bench': 1, 'storage': 1})

    def test_nothing_fits_returns_empty_and_records_decision(self):
        result = self.coordinator.admit_batch(
            'empty', [('huge', [{'bench': 7, 'storage': 7}])])
        self.assertEqual(result, [])
        rows = batch_rows(self.root, 'batch')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], 'empty')
        self.assertEqual(rows[0][3], 'confirmed')
        self.assertEqual(batch_rows(self.root, 'batch_member'), [])
        self.assertEqual(self.bench.held(), {})
        self.assertEqual(self.storage.held(), {})

    def test_empty_decision_is_frozen_when_capacity_changes_later(self):
        self.assertEqual(self.coordinator.reserve('holder', P66), 'committed')
        self.assertEqual(
            self.coordinator.admit_batch('b-empty', [('late', [P11])]), [])
        # Free both pools out-of-band to emulate a later capacity release.
        self.assertTrue(self.bench.release('holder', 6))
        self.assertTrue(self.storage.release('holder', 6))
        # Same batch resend still returns the original empty roster.
        self.assertEqual(
            self.coordinator.admit_batch('b-empty', [('late', [P11])]), [])
        # A fresh batch on the now-free capacity admits the identity.
        self.assertEqual(
            self.coordinator.admit_batch('b-new', [('late', [P11])]),
            [('late', P11)])

    def test_used_capacity_is_counted(self):
        self.assertEqual(self.coordinator.reserve('holder', {'bench': 5, 'storage': 5}),
                         'committed')
        # Only 1/1 remains; a 2/2 candidate cannot fit, a 1/1 can.
        result = self.coordinator.admit_batch('b', [
            ('big', [{'bench': 2, 'storage': 2}]),
            ('small', [P11]),
        ])
        self.assertEqual(result, [('small', P11)])

    def test_optimizer_direct_codes(self):
        normalized = validate_batch_candidates(HEADLINE)
        self.assertEqual(optimize_batch(normalized, 6, 6), (-1, 1, 0))
        normalized = validate_batch_candidates(
            [('a', [P11]), ('b', [P11]), ('c', [P11])])
        self.assertEqual(optimize_batch(normalized, 2, 2), (0, 0, -1))

    # ------------------------------------------------------------------
    # Input validation
    # ------------------------------------------------------------------

    def assert_invalid(self, batch_id='bad-batch', candidates=None):
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch(batch_id, candidates)

    def test_invalid_batch_identifiers(self):
        valid = [('a', [P11])]
        for bad in ('', 'bad id', 'bad!', 'x' * 65, 123, None):
            self.assert_invalid(batch_id=bad, candidates=valid)

    def test_invalid_candidate_container_and_count(self):
        valid_plan = [P11]
        self.assert_invalid(candidates=[])
        self.assert_invalid(candidates=())
        self.assert_invalid(candidates='not-a-list')
        self.assert_invalid(candidates=42)
        self.assert_invalid(candidates=[('a', valid_plan)] * 13)
        self.assert_invalid(candidates=[('a', valid_plan)] * 0)

    def test_invalid_candidate_shape_and_identity(self):
        self.assert_invalid(candidates=[('a', [P11], 'extra')])
        self.assert_invalid(candidates=[('a',)])
        self.assert_invalid(candidates=['just-an-identity'])
        self.assert_invalid(candidates=[42])
        self.assert_invalid(candidates=[('bad identity!', [P11])])
        self.assert_invalid(candidates=[('', [P11])])

    def test_duplicate_identities_in_batch_rejected(self):
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b', [('dup', [P11]), ('dup', [P11])])

    def test_invalid_plans(self):
        self.assert_invalid(candidates=[('a', [])])
        self.assert_invalid(candidates=[('a', [P11] * 4)])
        self.assert_invalid(candidates=[('a', P11)])  # plans not a list
        self.assert_invalid(candidates=[('a', ['not-a-plan'])])
        self.assert_invalid(candidates=[('a', [{'bench': 1}])])
        self.assert_invalid(candidates=[('a', [{'storage': 1}])])
        self.assert_invalid(candidates=[('a', [{'bench': 1, 'storage': 1, 'x': 1}])])
        for bad_units in (0, -1, 1.5, True, False, '1', 1_000_001):
            self.assert_invalid(candidates=[
                ('a', [{'bench': bad_units, 'storage': 1}])])
            self.assert_invalid(candidates=[
                ('a', [{'bench': 1, 'storage': bad_units}])])

    def test_duplicate_plans_rejected_regardless_of_key_order(self):
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b', [
                ('a', [{'bench': 1, 'storage': 2},
                       {'storage': 2, 'bench': 1}])])

    def test_non_callable_after_decision_rejected(self):
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b', [('a', [P11])],
                                          after_decision=42)

    def test_invalid_input_writes_no_batch_decision(self):
        bad_calls = [
            ('bad id', [('a', [P11])]),
            ('b', []),
            ('b', [('a', [])]),
            ('b', [('a', [P11]), ('a', [P11])]),
            ('b', [('a', [{'bench': 1, 'storage': 1},
                          {'bench': 1, 'storage': 1}])]),
        ]
        for batch_id, candidates in bad_calls:
            with self.assertRaises(AllocationError):
                self.coordinator.admit_batch(batch_id, candidates)
        self.assertEqual(batch_rows(self.root, 'batch'), [])
        self.assertEqual(batch_rows(self.root, 'batch_member'), [])

    # ------------------------------------------------------------------
    # Identity conflict rules
    # ------------------------------------------------------------------

    def test_candidate_with_committed_normal_record_rejected(self):
        self.assertEqual(self.coordinator.reserve('old', P11), 'committed')
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('new-b', [('old', [P11])])
        self.assertEqual(batch_rows(self.root, 'batch'), [])

    def test_candidate_with_aborted_normal_record_rejected(self):
        self.assertEqual(self.coordinator.reserve('holder', P66), 'committed')
        self.assertEqual(self.coordinator.reserve('dead', P11), 'aborted')
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('new-b', [('dead', [P11])])
        self.assertEqual(batch_rows(self.root, 'batch'), [])

    def test_candidate_admitted_by_another_batch_rejected(self):
        self.assertEqual(
            self.coordinator.admit_batch('b1', [('member', [P11])]),
            [('member', P11)])
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b2', [('member', [P11])])
        # The second batch produced no decision or links.
        self.assertEqual([r[0] for r in batch_rows(self.root, 'batch')], ['b1'])
        self.assertEqual(
            batch_rows(self.root, 'batch_member')[0][1], 'member')

    def test_candidate_that_used_a_handoff_voucher_rejected(self):
        self.assertEqual(self.coordinator.reserve('orig', {'bench': 2, 'storage': 2}),
                         'committed')
        voucher = self.coordinator.cancel('orig')
        self.assertEqual(self.bench.start_bench('winner', voucher), 'started')
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b-handoff', [('winner', [P11])])
        # The cancellation origin itself already has a normal record.
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b-orig', [('orig', [P11])])
        self.assertEqual([r[0] for r in batch_rows(self.root, 'batch')], [])

    def test_conflict_on_any_candidate_invalidates_whole_batch(self):
        # 'winner' is a voucher recipient; the other candidate is clean and
        # would be the only selected experiment, but the batch must be rejected.
        self.coordinator.reserve('orig', {'bench': 2, 'storage': 2})
        voucher = self.coordinator.cancel('orig')
        self.bench.start_bench('winner', voucher)
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b-all', [
                ('clean', [P11]),
                ('winner', [P11]),
            ])
        self.assertEqual(batch_rows(self.root, 'batch'), [])
        # The clean identity remains usable.
        self.assertEqual(
            self.coordinator.admit_batch('b-clean', [('clean', [P11])]),
            [('clean', P11)])

    # ------------------------------------------------------------------
    # Idempotent resend and notification semantics
    # ------------------------------------------------------------------

    def test_same_input_resend_returns_original_and_notifies_once(self):
        calls = []
        first = self.coordinator.admit_batch(
            'b', HEADLINE, after_decision=lambda roster: calls.append(roster))
        self.assertEqual(first, EXPECTED)
        # Shuffled plan-dict key order is the same ordered input; the callback
        # must not fire on replay.
        shuffled = [
            ('large', [{'storage': 6, 'bench': 6}]),
            ('flex', [{'storage': 6, 'bench': 6}, {'storage': 3, 'bench': 2}]),
            ('small', [{'storage': 2, 'bench': 3}]),
        ]
        second = self.coordinator.admit_batch(
            'b', shuffled, after_decision=lambda roster: calls.append(roster))
        self.assertEqual(second, EXPECTED)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0], EXPECTED)
        # A third replay without callback also returns the frozen roster.
        self.assertEqual(self.coordinator.admit_batch('b', HEADLINE), EXPECTED)

    def test_same_batch_id_reordered_candidates_rejected(self):
        self.coordinator.admit_batch('b', HEADLINE)
        reordered = [HEADLINE[1], HEADLINE[0], HEADLINE[2]]
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b', reordered)

    def test_same_batch_id_changed_plan_rejected(self):
        self.coordinator.admit_batch('b', [('a', [P11])])
        with self.assertRaises(AllocationError):
            self.coordinator.admit_batch('b', [('a', [{'bench': 2, 'storage': 1}])])

    def test_callback_exception_leaves_decision_durable_and_skips_callback_retry(self):
        def boom(_roster):
            raise RuntimeError('notifier crashed')

        with self.assertRaises(RuntimeError):
            self.coordinator.admit_batch('b', [('a', [P11])],
                                          after_decision=boom)
        # The batch is confirmed despite the notifier error.
        self.assertEqual([r[0] for r in batch_rows(self.root, 'batch')], ['b'])
        calls = []
        replay = self.coordinator.admit_batch(
            'b', [('a', [P11])], after_decision=lambda r: calls.append(r))
        self.assertEqual(replay, [('a', P11)])
        self.assertEqual(calls, [])
        self.assertEqual(self.coordinator.reserve('a', P11), 'committed')

    def test_callback_blocking_does_not_hold_coordinator_lock(self):
        # Simulate the acceptance window in-process with a thread blocked inside
        # the notification; another Coordinator on the same databases must be
        # able to allocate immediately.
        entered = threading.Event()
        release = threading.Event()

        def notify(_roster):
            entered.set()
            release.wait(timeout=10)

        worker = threading.Thread(
            target=self.coordinator.admit_batch,
            args=('b-block', [('a', [P11])]),
            kwargs={'after_decision': notify})
        worker.start()
        self.assertTrue(entered.wait(timeout=5))
        try:
            other, other_pools = open_system(self.root, create=False)
            start = time.perf_counter()
            self.assertEqual(other.reserve('other', P11), 'committed')
            elapsed = time.perf_counter() - start
            self.assertLess(elapsed, 1.5)
            self.assertEqual(sum(other_pools['bench'].held().values()), 2)
        finally:
            release.set()
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())

    # ------------------------------------------------------------------
    # Integration with reserve / recover / cancel
    # ------------------------------------------------------------------

    def test_admitted_members_replay_and_reject_plan_change(self):
        self.coordinator.admit_batch('b', HEADLINE)
        self.assertEqual(
            self.coordinator.reserve('flex', {'bench': 2, 'storage': 3}),
            'committed')
        self.assertEqual(
            self.coordinator.reserve('small', {'bench': 3, 'storage': 2}),
            'committed')
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('flex', P11)
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('small', P66)

    def test_recover_is_idempotent_for_settled_batch(self):
        self.coordinator.admit_batch('b', HEADLINE)
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.coordinator.recover(), {})
        self.assertEqual(self.bench.held(), {'committed': 5})
        self.assertEqual(self.storage.held(), {'committed': 5})

    def test_cancel_one_batch_member_keeps_roster_and_other_member(self):
        self.coordinator.admit_batch('b', HEADLINE)
        voucher = self.coordinator.cancel('flex')
        self.assertTrue(voucher)
        self.assertEqual(self.coordinator.recover(), {})
        # flex storage returned; flex bench batch stays bound to the voucher.
        self.assertEqual(self.storage.held(), {'committed': 2})  # small 2
        self.assertEqual(self.bench.held(), {'committed': 5})     # flex2+small3
        # The frozen batch list is unchanged and the other member still replays.
        self.assertEqual(self.coordinator.admit_batch('b', HEADLINE), EXPECTED)
        self.assertEqual(
            self.coordinator.reserve('small', {'bench': 3, 'storage': 2}),
            'committed')
        # The cancelled member's original reserve still reports historical
        # committed and its changed plan is still rejected.
        self.assertEqual(
            self.coordinator.reserve('flex', {'bench': 2, 'storage': 3}),
            'committed')
        with self.assertRaises(AllocationError):
            self.coordinator.reserve('flex', P11)

    def test_same_batch_concurrent_threads_get_one_decision(self):
        results = {}
        errors = {}
        barrier = threading.Barrier(2, timeout=5)

        def submit(key, candidates):
            try:
                coordinator, _pools = open_system(self.root, create=False)
                barrier.wait()
                results[key] = coordinator.admit_batch('same-b', candidates)
            except AllocationError as exc:
                errors[key] = str(exc)

        same_input = HEADLINE
        t1 = threading.Thread(target=submit, args=('one', same_input))
        t2 = threading.Thread(target=submit, args=('two', same_input))
        t1.start(); t2.start()
        t1.join(timeout=15); t2.join(timeout=15)
        self.assertFalse(t1.is_alive() and t2.is_alive())
        self.assertEqual(errors, {}, errors)
        self.assertEqual(results['one'], EXPECTED)
        self.assertEqual(results['two'], EXPECTED)
        # Exactly one set of member occupancy.
        self.assertEqual(self.bench.held(), {'committed': 5})
        self.assertEqual(self.storage.held(), {'committed': 5})
        self.assertEqual(len(batch_rows(self.root, 'batch')), 1)
        self.assertEqual(len(batch_rows(self.root, 'batch_member')), 2)

    def test_concurrent_same_id_different_input_one_wins(self):
        outcomes = {}
        barrier = threading.Barrier(2, timeout=5)

        def submit(key, candidates):
            coordinator, _pools = open_system(self.root, create=False)
            barrier.wait()
            try:
                outcomes[key] = ('ok', coordinator.admit_batch('clash', candidates))
            except AllocationError as exc:
                outcomes[key] = ('err', str(exc))

        t1 = threading.Thread(target=submit, args=('a', [('a-exp', [P11])]))
        t2 = threading.Thread(target=submit, args=('b', [('b-exp', [{'bench': 2, 'storage': 2}])]))
        t1.start(); t2.start()
        t1.join(timeout=15); t2.join(timeout=15)
        ok = [k for k, v in outcomes.items() if v[0] == 'ok']
        err = [k for k, v in outcomes.items() if v[0] == 'err']
        self.assertEqual(len(ok), 1, outcomes)
        self.assertEqual(len(err), 1, outcomes)
        self.assertEqual(len(batch_rows(self.root, 'batch')), 1)

    # ------------------------------------------------------------------
    # Real subprocess interruption windows
    # ------------------------------------------------------------------

    def _kill_worker(self, proc):
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        self.assertLess(proc.returncode, 0)

    def test_pre_decision_kill_clears_tentative_holds(self):
        proc = ba.run_worker('predecision-hold', self.root)
        try:
            line = ba.read_stdout_line(proc, 'PREPARED')
            self.assertIn('flex 2', line)
            self.assertIsNone(proc.poll())
        finally:
            self._kill_worker(proc)

        coordinator, pools = open_system(self.root, create=False)
        recovered = coordinator.recover()
        self.assertEqual(recovered, {'flex': 'aborted', 'small': 'aborted'}, recovered)
        self.assertEqual(pools['bench'].held(), {})
        self.assertEqual(pools['storage'].held(), {})
        self.assertEqual(batch_rows(self.root, 'batch'), [])
        # The tentative identities settled as ordinary aborted decisions and
        # replay their historical outcome.
        self.assertEqual(
            coordinator.reserve('flex', {'bench': 2, 'storage': 3}), 'aborted')
        self.assertEqual(coordinator.recover(), {})

    def test_post_confirmation_kill_completes_whole_batch(self):
        proc = ba.run_worker('postconfirm-hold', self.root)
        try:
            ba.read_stdout_line(proc, 'POSTCONFIRM')
            self.assertIsNone(proc.poll())
            # The durable batch decision is visible while the process is stuck.
            self.assertEqual(len(batch_rows(self.root, 'batch')), 1)
            row = batch_rows(self.root, 'batch')[0]
            self.assertEqual(row[0], ba.BATCH_ID)
            self.assertEqual(row[3], 'confirmed')
        finally:
            self._kill_worker(proc)

        coordinator, pools = open_system(self.root, create=False)
        recovered = coordinator.recover()
        self.assertEqual(recovered, {'flex': 'committed', 'small': 'committed'},
                         recovered)
        self.assertEqual(pools['bench'].held(), {'committed': 5})
        self.assertEqual(pools['storage'].held(), {'committed': 5})
        # Repeated recovery never double-deducts.
        self.assertEqual(coordinator.recover(), {})
        self.assertEqual(pools['bench'].held(), {'committed': 5})
        # Same batch resend yields the original roster.
        self.assertEqual(
            coordinator.admit_batch(ba.BATCH_ID, ba.HEADLINE_CANDIDATES),
            EXPECTED)

    def test_full_acceptance_script(self):
        result = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py')],
            cwd=str(PROJECT), capture_output=True, text=True, timeout=120)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('BATCH ACCEPTANCE PASSED', result.stdout)
        self.assertIn('concurrent two reserves:', result.stdout)
        # The script itself asserts the measured boundary is <= 1.5s; parse it
        # here as well to keep the margin explicit in the unit suite.
        for line in result.stdout.splitlines():
            if 'concurrent two reserves:' in line:
                elapsed_ms = float(line.split('in ')[1].split('ms')[0])
                self.assertLessEqual(elapsed_ms / 1000.0, 1.5)
                break
        else:
            self.fail('timing line missing')


if __name__ == '__main__':
    unittest.main(verbosity=2)
