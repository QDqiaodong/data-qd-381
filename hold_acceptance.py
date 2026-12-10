#!/usr/bin/env python3
"""End-to-end acceptance for dual-pool approval holds (Coordinator.hold /
Coordinator.confirm_hold).

Mirrors the task's acceptance scenario with bench=9 and storage=8:

1. Keep one 1/1 experiment and one valid bench voucher occupying 1 bench
   unit (a cancelled 1/1 origin whose storage was returned by recover).
2. Create two 3/3 holds with the same expiry instant on a shared injectable
   clock (a clock file read by every process of the ledger).
3. Before expiry a ordinary 1/2 reserve is rejected (storage has only 1 free
   after the two 3/3 reservations).
4. Confirm the first hold before expiry to ``approved-a``; its zero-arg
   notification prints CALLBACK and stays blocked.  Advance the shared clock
   to the common expiry second while the notification is still stuck.
5. Another caller confirms the second hold -> ``expired`` and immediately
   submits a batch whose candidates are only 4/4, 2/2, 2/2.  The optimizer
   admits only the two 2/2 candidates (count 2 beats the single 4/4).  The
   span from the second confirm start to the batch return is under 2 seconds
   while the first notification has not returned.
6. Handing the retained voucher to ``approved-a`` (already owns bench rows)
   is rejected even via a bench-only Pool; the same voucher handed to a fresh
   eligible identity succeeds.
7. SIGKILL the blocked notifier process, reopen the ledger and recover: the
   two pools hold exactly 9 and 8 units; the original confirmation and the
   frozen batch replay; the approved experiment can be cancelled normally.

Run:  python3 -B hold_acceptance.py
"""
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import AllocationError, Coordinator, Pool  # noqa: E402

BENCH_LIMIT = 9
STORAGE_LIMIT = 8
KEEP_EXP = 'keep-exp'
VOUCHER_ORIGIN = 'vouch-origin'
HOLD_ONE = 'hold-1'
HOLD_TWO = 'hold-2'
APPROVED_A = 'approved-a'
APPROVED_B = 'approved-b'
SUCCESSOR = 'successor-c'
BATCH_ID = 'batch-timed'
HOLD_PLAN = {'bench': 3, 'storage': 3}
CANDIDATES = [
    ('cand-4', [{'bench': 4, 'storage': 4}]),
    ('cand-2a', [{'bench': 2, 'storage': 2}]),
    ('cand-2b', [{'bench': 2, 'storage': 2}]),
]
EXPECTED_ROSTER = [
    ['cand-2a', {'bench': 2, 'storage': 2}],
    ['cand-2b', {'bench': 2, 'storage': 2}],
]
# Fixed integer clock base well inside the signed 64-bit deadline range.
CLOCK_BASE = 2_000_000_000
DEADLINE_OFFSET = 100
PRE_CONFIRM_CLOCK = CLOCK_BASE + 50
EXPIRY_CLOCK = CLOCK_BASE + DEADLINE_OFFSET
TIMING_LIMIT_SECONDS = 2.0


def file_clock(clock_file: Path):
    def _clock():
        return int(clock_file.read_text().strip())
    return _clock


def write_clock(clock_file: Path, value: int) -> None:
    clock_file.write_text(str(value))


def open_system(root: Path, clock_file: Path, *, create=False):
    pools = {
        'bench': Pool.initialize(root / 'bench.sqlite', BENCH_LIMIT) if create
        else Pool(root / 'bench.sqlite'),
        'storage': Pool.initialize(root / 'storage.sqlite', STORAGE_LIMIT) if create
        else Pool(root / 'storage.sqlite'),
    }
    coordinator = Coordinator(root / 'coordinator.sqlite', pools,
                               clock=file_clock(clock_file))
    return coordinator, pools


def read_stdout_line(process, prefix, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        line = process.stdout.readline()
        if not line:
            if process.poll() is not None:
                err = process.stderr.read() if process.stderr else ''
                if isinstance(err, bytes):
                    err = err.decode()
                raise RuntimeError(f'worker exited early: {err}')
            time.sleep(0.01)
            continue
        line = line.strip()
        if line.startswith(prefix):
            return line[len(prefix):]
    raise TimeoutError(f'timed out waiting for {prefix}')


def run_worker(mode, root: Path, clock_file: Path, *args):
    cmd = [sys.executable, '-B', str(PROJECT / 'hold_acceptance.py'),
           'worker', mode, str(root), str(clock_file), *args]
    return subprocess.Popen(cmd, cwd=str(PROJECT), stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, bufsize=1)


# ---------------------------------------------------------------------------
# Worker modes (fresh interpreter processes sharing the clock file)
# ---------------------------------------------------------------------------

def worker_confirm_block(root: Path, clock_file: Path, hold_id: str,
                         identity: str) -> None:
    coordinator, _pools = open_system(root, clock_file)

    def notify():
        print('CALLBACK', flush=True)
        # Stay inside the first-confirmation notification until the driver
        # SIGKILLs this process.  The confirmation is already durable and the
        # coordinator lock has been released.
        sys.stdin.buffer.read(1)

    result = coordinator.confirm_hold(hold_id, identity, after_decision=notify)
    print('CONFIRM=' + result, flush=True)


def worker_expire_and_batch(root: Path, clock_file: Path) -> None:
    coordinator, _pools = open_system(root, clock_file)
    started = time.perf_counter()
    expired = coordinator.confirm_hold(HOLD_TWO, APPROVED_B)
    roster = coordinator.admit_batch(BATCH_ID, CANDIDATES)
    elapsed = time.perf_counter() - started
    print('RESULT=' + json.dumps({
        'confirm': expired,
        'roster': [[identity, plan] for identity, plan in roster],
        'seconds': elapsed,
    }, sort_keys=True), flush=True)


class FinishBlockCoordinator(Coordinator):
    """Block inside the confirm's pool-commit materialization window.

    The coordinator transaction has already flipped the decision to
    committed (done=0) and the hold to committed; pool rows are still
    'prepared' because ``_finish`` has not run.  The driver SIGKILLs this
    process and recovery must complete the commits exactly once.
    """

    def _finish(self, identity, plan, state):
        print('AT-FINISH', flush=True)
        sys.stdin.buffer.read(1)
        return super()._finish(identity, plan, state)


def worker_confirm_finish_block(root: Path, clock_file: Path, hold_id: str,
                                 identity: str) -> None:
    pools = {
        'bench': Pool(root / 'bench.sqlite'),
        'storage': Pool(root / 'storage.sqlite'),
    }
    coordinator = FinishBlockCoordinator(
        root / 'coordinator.sqlite', pools, clock=file_clock(clock_file))
    coordinator.confirm_hold(hold_id, identity)


def worker_main(argv):
    mode = argv[0]
    root = Path(argv[1])
    clock_file = Path(argv[2])
    if mode == 'confirm-block':
        worker_confirm_block(root, clock_file, argv[3], argv[4])
    elif mode == 'expire-batch':
        worker_expire_and_batch(root, clock_file)
    elif mode == 'confirm-finish-block':
        worker_confirm_finish_block(root, clock_file, argv[3], argv[4])
    else:
        raise SystemExit(f'unknown worker mode {mode}')


def main() -> int:
    root = Path(tempfile.mkdtemp(prefix='hold-acceptance-'))
    clock_file = root / 'clock.txt'
    write_clock(clock_file, CLOCK_BASE)
    print(f'fixture root: {root}')

    coordinator, pools = open_system(root, clock_file, create=True)
    bench = pools['bench']
    storage = pools['storage']
    deadline = CLOCK_BASE + DEADLINE_OFFSET

    # Step 1: one retained 1/1 experiment.
    assert coordinator.reserve(KEEP_EXP, {'bench': 1, 'storage': 1}) == 'committed'
    # One valid voucher backed by a 1-bench cancelled origin; its storage is
    # returned by recover while the bench batch stays occupied by the slip.
    assert coordinator.reserve(VOUCHER_ORIGIN, {'bench': 1, 'storage': 1}) == 'committed'
    voucher = coordinator.cancel(VOUCHER_ORIGIN)
    assert isinstance(voucher, str) and voucher
    assert coordinator.recover() == {}
    assert sum(bench.held().values()) == 2          # keep-exp 1 + origin 1
    assert sum(storage.held().values()) == 1        # keep-exp only
    print('1. retained 1/1 experiment and one 1-bench valid voucher')

    # Step 2: two same-expiry 3/3 holds.
    assert coordinator.hold(HOLD_ONE, HOLD_PLAN, deadline=deadline) == 'held'
    assert coordinator.hold(HOLD_TWO, HOLD_PLAN, deadline=deadline) == 'held'
    # Replays are historical and parameter-frozen.
    assert coordinator.hold(HOLD_ONE, dict(HOLD_PLAN), deadline=deadline) == 'held'
    try:
        coordinator.hold(HOLD_ONE, {'bench': 4, 'storage': 3}, deadline=deadline)
    except AllocationError:
        pass
    else:
        raise AssertionError('changed hold plan was accepted')
    print('2. two 3/3 holds accepted at deadline', deadline)

    # Step 3: before expiry a 1/2 ordinary application must be rejected:
    # bench free is exactly 1 (2 ordinary + 6 held = 8 of 9) while storage
    # free is only 1 (1 ordinary + 6 held = 7 of 8).
    assert coordinator.reserve('before-deadline', {'bench': 1, 'storage': 2}) == 'aborted'
    assert sum(bench.held().values()) == 2
    assert sum(storage.held().values()) == 1
    print('3. pre-expiry 1/2 reserve rejected; occupancy unchanged')

    # Step 4: confirm the first hold before expiry with a stuck notification.
    write_clock(clock_file, PRE_CONFIRM_CLOCK)
    holder = run_worker('confirm-block', root, clock_file, HOLD_ONE, APPROVED_A)
    try:
        callback_line = read_stdout_line(holder, 'CALLBACK', timeout=20)
        assert callback_line == '', callback_line
        print('4. first hold confirmed; notification entered and blocked')

        # Step 5: advance the shared clock to the common expiry second while
        # the first notifier is still stuck.
        write_clock(clock_file, EXPIRY_CLOCK)

        # Step 6: the other caller expires the second hold and immediately
        # submits the 4/4, 2/2, 2/2 batch.
        batch_proc = run_worker('expire-batch', root, clock_file)
        try:
            payload = read_stdout_line(batch_proc, 'RESULT=', timeout=20)
            batch_proc.wait(timeout=20)
        finally:
            if batch_proc.poll() is None:
                batch_proc.kill()
                batch_proc.wait(timeout=5)
        if batch_proc.returncode != 0:
            raise RuntimeError(
                f'expire-batch worker failed: '
                f'{batch_proc.stderr.read() if batch_proc.stderr else ""}')
        data = json.loads(payload)
        assert data['confirm'] == 'expired', data
        assert data['roster'] == EXPECTED_ROSTER, data['roster']
        assert data['seconds'] < TIMING_LIMIT_SECONDS, data['seconds']
        # The first notification must still be stuck (its worker alive).
        assert holder.poll() is None, 'first notification worker exited early'
        print(f'5. second hold expired; batch admitted only the two 2/2 '
              f'roster entries in {data["seconds"]*1000:.1f}ms '
              f'(limit {TIMING_LIMIT_SECONDS:.0f}s); first callback still stuck')

        # Step 7: the retained voucher cannot hand the bench to the approved
        # experiment (it already owns committed bench rows); a fresh eligible
        # identity with the same valid voucher succeeds.  Use a bench-only
        # Pool exactly like the standalone handoff path.
        bench_only = Pool(root / 'bench.sqlite')
        try:
            bench_only.start_bench(APPROVED_A, voucher)
        except AllocationError as exc:
            print('6. voucher handoff to approved experiment rejected:', exc)
        else:
            raise AssertionError('voucher was handed to the approved experiment')
        assert bench_only.start_bench(SUCCESSOR, voucher) == 'started'
        print('7. same voucher handed to fresh eligible identity', SUCCESSOR)
    finally:
        # Step 8: terminate the blocked notifier party.
        if holder.poll() is None:
            holder.kill()
            holder.wait(timeout=5)
    assert holder.returncode < 0, holder.returncode
    print('8. blocked confirmation process terminated (returncode',
          holder.returncode, ')')

    # Step 9: reopen the ledger and recover repeatedly; occupancy is exactly
    # bench=9 and storage=8 and nothing is double counted.
    reopened, reopened_pools = open_system(root, clock_file)
    assert reopened.recover() == {}
    assert reopened.recover() == {}
    bench_total = sum(Pool(root / 'bench.sqlite').held().values())
    storage_total = sum(Pool(root / 'storage.sqlite').held().values())
    bench_held = Pool(root / 'bench.sqlite').held()
    storage_held = Pool(root / 'storage.sqlite').held()
    assert bench_total == BENCH_LIMIT, (bench_held, bench_total)
    assert storage_total == STORAGE_LIMIT, (storage_held, storage_total)
    print(f'9. after reopen/recover pools hold exactly bench={bench_total} '
          f'({bench_held}), storage={storage_total} ({storage_held})')

    # Step 10: the original approval and the frozen batch still replay; the
    # expired hold stays expired and the historical hold replay stays held.
    assert reopened.confirm_hold(HOLD_ONE, APPROVED_A) == 'committed'
    assert reopened.reserve(APPROVED_A, HOLD_PLAN) == 'committed'
    replay_roster = reopened.admit_batch(BATCH_ID, CANDIDATES)
    assert [[i, p] for i, p in replay_roster] == EXPECTED_ROSTER, replay_roster
    assert reopened.confirm_hold(HOLD_TWO, APPROVED_B) == 'expired'
    assert reopened.hold(HOLD_TWO, HOLD_PLAN, deadline=deadline) == 'held'
    print('10. approval, reserve and frozen batch replay after reopen')

    # The approved experiment is fully settled and can be cancelled normally;
    # its bench batch issues a fresh voucher and its storage returns via
    # recovery without disturbing the other occupants.
    approved_voucher = reopened.cancel(APPROVED_A)
    assert approved_voucher and approved_voucher != voucher
    assert reopened.recover() == {}
    assert sum(Pool(root / 'bench.sqlite').held().values()) == 9
    assert sum(Pool(root / 'storage.sqlite').held().values()) == 5
    print('11. approved experiment cancelled and its storage returned; '
          'bench still 9, storage now 5')

    print('\nHOLD ACCEPTANCE PASSED')
    print(f'root={root}')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'worker':
        worker_main(sys.argv[2:])
    else:
        raise SystemExit(main())
