#!/usr/bin/env python3
"""End-to-end acceptance for atomic batch admission (Coordinator.admit_batch).

Mirrors the task's acceptance scenario on two capacity-6 pools:

1. Candidates in order: ``large`` with only 6/6; ``flex`` with 6/6 then 2/3;
   ``small`` with only 3/2.  The batch decision must be ``flex`` on 2/3 and
   ``small`` on 3/2 (two experiments, the maximum feasible count).
2. The batch caller blocks inside the confirmation notification while the whole
   batch is already durable and settled and the coordinator lock is released.
3. In that window another process applies two fresh 1/1 experiments
   sequentially: the first ``committed``, the second ``aborted``; the boundary
   from the first reserve call to the second return is at most 1.5 seconds.
4. The unselected ``large`` identity is still free: a new batch containing it
   is accepted as input (returns an empty roster at full occupancy) and an
   ordinary 6/6 reserve yields ``aborted`` (capacity), never an identity error.
5. SIGKILL the blocked batch process, reopen and ``recover()``: both pools hold
   exactly 6 units (batch 5 + the first newcomer 1).
6. Re-sending the same batch id with the same ordered input returns the
   original roster; admitted members replay their original plan as
   ``committed`` and reject a changed plan.

There are also worker modes for the pre-confirmation and
post-confirmation interruption fixtures used by test_batch.py.

Run:  python3 -B batch_acceptance.py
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

BATCH_ID = 'batch-headline'
HEADLINE_CANDIDATES = [
    ('large', [{'bench': 6, 'storage': 6}]),
    ('flex', [{'bench': 6, 'storage': 6}, {'bench': 2, 'storage': 3}]),
    ('small', [{'bench': 3, 'storage': 2}]),
]
EXPECTED_ROSTER = [
    ['flex', {'bench': 2, 'storage': 3}],
    ['small', {'bench': 3, 'storage': 2}],
]
TIMEOUT_SECONDS = 1.5


def open_existing(root: Path):
    pools = {
        'bench': Pool(root / 'bench.sqlite'),
        'storage': Pool(root / 'storage.sqlite'),
    }
    return Coordinator(root / 'coordinator.sqlite', pools), pools


def read_stdout_line(process, prefix, timeout=15):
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


def run_worker(mode, root: Path, *args):
    cmd = [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py'),
           'worker', mode, str(root), *args]
    return subprocess.Popen(cmd, cwd=str(PROJECT), stdin=subprocess.PIPE,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                             text=True, bufsize=1)


# ---------------------------------------------------------------------------
# Worker modes (fresh interpreter processes)
# ---------------------------------------------------------------------------

def worker_hold(root: Path) -> None:
    coordinator, _pools = open_existing(root)

    def notify(result):
        print('NOTIFY=' + json.dumps(result, sort_keys=True), flush=True)
        # Stay inside the confirmation notification until the driver kills us.
        sys.stdin.buffer.read(1)

    result = coordinator.admit_batch(BATCH_ID, HEADLINE_CANDIDATES,
                                     after_decision=notify)
    print('RETURNED=' + json.dumps(result, sort_keys=True), flush=True)


def worker_two_reserve(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    started = time.perf_counter()
    first = coordinator.reserve('probe-one', {'bench': 1, 'storage': 1})
    after_first = time.perf_counter()
    second = coordinator.reserve('probe-two', {'bench': 1, 'storage': 1})
    finished = time.perf_counter()
    print('RESULTS=' + json.dumps([first, second]), flush=True)
    print(f'ELAPSED={finished - started:.6f}', flush=True)
    print(f'FIRST_ONLY={after_first - started:.6f}', flush=True)


def worker_large_batch(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    result = coordinator.admit_batch(
        'batch-large', [('large', [{'bench': 6, 'storage': 6}])])
    print('LARGE_BATCH=' + json.dumps(result, sort_keys=True), flush=True)


def worker_large_probe(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    try:
        outcome = coordinator.reserve('large', {'bench': 6, 'storage': 6})
    except AllocationError as exc:
        print('LARGE=AllocationError:' + str(exc), flush=True)
        return
    print('LARGE=' + str(outcome), flush=True)


def worker_resend(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    result = coordinator.admit_batch(BATCH_ID, HEADLINE_CANDIDATES)
    print('RESEND=' + json.dumps([[i, p] for i, p in result], sort_keys=True),
          flush=True)


def worker_member_checks(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    assert coordinator.reserve('flex', {'bench': 2, 'storage': 3}) == 'committed'
    assert coordinator.reserve('small', {'bench': 3, 'storage': 2}) == 'committed'
    try:
        coordinator.reserve('flex', {'bench': 1, 'storage': 1})
    except AllocationError:
        print('CHANGED_REJECTED', flush=True)
    else:
        raise SystemExit('changed flex plan was not rejected')
    print('MEMBER_OK', flush=True)


class _PostConfirmCoordinator(Coordinator):
    """Blocks inside the first ``_finish`` after the batch decision is durable."""

    def __init__(self, path, pools):
        super().__init__(path, pools)
        self._blocked = False

    def _finish(self, identity, plan, state):
        if not self._blocked:
            self._blocked = True
            print('POSTCONFIRM', flush=True)
            sys.stdin.buffer.read(1)
        return super()._finish(identity, plan, state)


def worker_postconfirm_hold(root: Path) -> None:
    pools = {
        'bench': Pool(root / 'bench.sqlite'),
        'storage': Pool(root / 'storage.sqlite'),
    }
    coordinator = _PostConfirmCoordinator(root / 'coordinator.sqlite', pools)
    coordinator.admit_batch(BATCH_ID, HEADLINE_CANDIDATES)


class _BlockingBench(Pool):
    """Blocks inside the first bench preparation of the batch."""

    def prepare(self, identity, units):
        super().prepare(identity, units)
        print(f'PREPARED {identity} {units}', flush=True)
        sys.stdin.buffer.read(1)


def worker_predecision_hold(root: Path) -> None:
    pools = {
        'bench': _BlockingBench(root / 'bench.sqlite'),
        'storage': Pool(root / 'storage.sqlite'),
    }
    coordinator = Coordinator(root / 'coordinator.sqlite', pools)
    coordinator.admit_batch(BATCH_ID, HEADLINE_CANDIDATES)


def worker_main(argv):
    mode = argv[0]
    root = Path(argv[1])
    if mode == 'hold':
        worker_hold(root)
    elif mode == 'two-reserve':
        worker_two_reserve(root)
    elif mode == 'large-batch':
        worker_large_batch(root)
    elif mode == 'large-probe':
        worker_large_probe(root)
    elif mode == 'resend':
        worker_resend(root)
    elif mode == 'member-checks':
        worker_member_checks(root)
    elif mode == 'postconfirm-hold':
        worker_postconfirm_hold(root)
    elif mode == 'predecision-hold':
        worker_predecision_hold(root)
    else:
        raise SystemExit(f'unknown worker mode {mode}')


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

def main() -> int:
    root = Path(tempfile.mkdtemp(prefix='batch-accept-'))
    print(f'fixture root: {root}')
    bench_path = root / 'bench.sqlite'
    storage_path = root / 'storage.sqlite'
    coordinator_path = root / 'coordinator.sqlite'

    pools = {
        'bench': Pool.initialize(bench_path, 6),
        'storage': Pool.initialize(storage_path, 6),
    }
    Coordinator(coordinator_path, pools)

    # Step 1: the batch caller stops inside the first confirmation notification.
    batch_proc = run_worker('hold', root)
    try:
        marker = read_stdout_line(batch_proc, 'NOTIFY=')
        roster = json.loads(marker)
        assert roster == EXPECTED_ROSTER, roster
        print('1. confirmed roster while caller blocks in after_decision:', roster)

        # The decision must already be readable as a complete batch from the
        # driver's own fresh connection set.
        probe, probe_pools = open_existing(root)
        assert probe.admit_batch  # API present
        held_at_notify = {name: sum(p.held().values())
                          for name, p in probe_pools.items()}
        assert held_at_notify == {'bench': 5, 'storage': 5}, held_at_notify
        print('2. at notification time durable occupancy is', held_at_notify)

        # Step 2: another process reserves two fresh 1/1 experiments while the
        # batch process remains blocked in the notification.
        timing = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py'),
             'worker', 'two-reserve', str(root)],
            cwd=str(PROJECT), capture_output=True, text=True, timeout=30)
        assert timing.returncode == 0, timing.stderr + timing.stdout
        results_line = [ln for ln in timing.stdout.splitlines()
                        if ln.startswith('RESULTS=')][0]
        elapsed_line = [ln for ln in timing.stdout.splitlines()
                        if ln.startswith('ELAPSED=')][0]
        results = json.loads(results_line[len('RESULTS='):])
        elapsed = float(elapsed_line[len('ELAPSED='):])
        assert results == ['committed', 'aborted'], results
        assert elapsed <= TIMEOUT_SECONDS, f'reserve boundary took {elapsed:.3f}s'
        print(f'3. concurrent two reserves: {results} in {elapsed*1000:.1f}ms '
              f'(limit {TIMEOUT_SECONDS}s)')

        # Step 3: the unselected large identity is still a free identity.
        large_batch = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py'),
             'worker', 'large-batch', str(root)],
            cwd=str(PROJECT), capture_output=True, text=True, timeout=30)
        assert large_batch.returncode == 0, large_batch.stderr + large_batch.stdout
        lb_line = [ln for ln in large_batch.stdout.splitlines()
                   if ln.startswith('LARGE_BATCH=')][0]
        large_roster = json.loads(lb_line[len('LARGE_BATCH='):])
        assert large_roster == [], large_roster  # full pools: nothing fits
        print('4. large accepted as a fresh batch candidate; empty roster at '
              'full capacity (no identity conflict)')

        large_probe = subprocess.run(
            [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py'),
             'worker', 'large-probe', str(root)],
            cwd=str(PROJECT), capture_output=True, text=True, timeout=30)
        assert large_probe.returncode == 0, large_probe.stderr + large_probe.stdout
        lp_line = [ln for ln in large_probe.stdout.splitlines()
                   if ln.startswith('LARGE=')][0]
        assert lp_line == 'LARGE=aborted', lp_line
        print('5. ordinary reserve(large, 6/6) reached capacity and returned '
              'aborted (identity was never consumed by the batch)')
    finally:
        if batch_proc.poll() is None:
            batch_proc.kill()
            batch_proc.wait(timeout=5)
        if batch_proc.stdin is not None:
            try:
                batch_proc.stdin.close()
            except OSError:
                pass
    assert batch_proc.returncode < 0, batch_proc.returncode
    print('6. blocked batch process terminated with signal', batch_proc.returncode)

    # Step 4: reopen and recover the complete confirmed batch occupancy.
    coordinator, pools = open_existing(root)
    recovered = coordinator.recover()
    assert recovered == {}, recovered
    assert coordinator.recover() == {}, 'repeat recover must be a no-op'
    held = {name: pool.held() for name, pool in pools.items()}
    totals = {name: sum(states.values()) for name, states in held.items()}
    assert totals == {'bench': 6, 'storage': 6}, (held, totals)
    assert held == {'bench': {'committed': 6}, 'storage': {'committed': 6}}, held
    print('7. after reopen + recover occupancy is exactly bench=6 storage=6:', held)

    # Step 5: same batch id + same ordered input returns the original roster.
    resend = subprocess.run(
        [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py'),
         'worker', 'resend', str(root)],
        cwd=str(PROJECT), capture_output=True, text=True, timeout=30)
    assert resend.returncode == 0, resend.stderr + resend.stdout
    rs_line = [ln for ln in resend.stdout.splitlines()
               if ln.startswith('RESEND=')][0]
    resent = json.loads(rs_line[len('RESEND='):])
    assert resent == EXPECTED_ROSTER, resent
    print('8. same batch resend returned the original roster:', resent)

    # Step 6: admitted members replay the original plan as committed and reject
    # a changed plan.
    checks = subprocess.run(
        [sys.executable, '-B', str(PROJECT / 'batch_acceptance.py'),
         'worker', 'member-checks', str(root)],
        cwd=str(PROJECT), capture_output=True, text=True, timeout=30)
    assert checks.returncode == 0, checks.stderr + checks.stdout
    assert 'MEMBER_OK' in checks.stdout and 'CHANGED_REJECTED' in checks.stdout, \
        checks.stdout + checks.stderr
    print('9. admitted members replay original plans as committed; changed '
          'plans rejected')

    # A final in-process cancellation of one admitted member follows the normal
    # rules without disturbing the batch roster or the other member.
    voucher = coordinator.cancel('flex')
    assert isinstance(voucher, str) and voucher
    assert coordinator.recover() == {}
    held_after_cancel = {name: pool.held() for name, pool in pools.items()}
    # flex storage 3 is released by recover; flex bench 2 stays (voucher batch).
    assert held_after_cancel['storage'] == {'committed': 3}, held_after_cancel
    assert held_after_cancel['bench'] == {'committed': 6}, held_after_cancel
    assert coordinator.admit_batch(BATCH_ID, HEADLINE_CANDIDATES) == [
        ('flex', {'bench': 2, 'storage': 3}),
        ('small', {'bench': 3, 'storage': 2}),
    ]
    print('10. cancelling one admitted member uses the ordinary rules; the '
          'batch roster and the other member stay valid')

    print('\nBATCH ACCEPTANCE PASSED')
    print(f'root={root}')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'worker':
        worker_main(sys.argv[2:])
    else:
        raise SystemExit(main())
