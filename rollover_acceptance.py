#!/usr/bin/env python3
"""End-to-end acceptance for online archival-pool rollover (Coordinator).

Mirrors the task's acceptance scenario on a shared ``bench`` of capacity 12
and two archival pools (original + replacement) each of capacity 6:

1. The original ledger carries the legacy batch roster ``alpha`` 4/4 and
   ``beta`` 2/2 on the original storage pool (exactly 6/6).
2. ``begin_storage_rollover`` binds an independent initialized empty
   replacement pool; the same pool re-sent is a no-op success while another
   pool is refused.  A Coordinator instance opened BEFORE the enablement
   routes its next allocations to the replacement.
3. A new experiment ``pioneer`` takes 1 unit in the replacement.
4. The original storage pool is made unwritable.  Migrating ``alpha`` in a
   real coordinator subprocess confirms and reaches its blocked
   ``after_decision`` notification within two seconds; at that instant
   ``storage_site('alpha')`` is ``replacement`` and the replacement holds
   pioneer 1 + alpha 4 = 5.
5. While the notification stays blocked, the driver's own pre-rollover
   coordinator submits two fresh 1/1 reservations back to back:
   ``committed`` then ``aborted``, with the boundary under two seconds.
6. SIGKILL the migration process, restore the original pool permissions and
   reopen + ``recover()``: the deferred return gives the original pool back
   alpha's 4 units, leaving only ``beta``'s 2.
7. Migrating ``beta`` is now ``blocked`` because the replacement is full
   (6/6); attribution and usage are unchanged.
8. Cancel ``alpha`` and recover: the voucher is issued and alpha's quota is
   returned to its CURRENT site (the replacement), freeing 4; ``beta`` then
   migrates successfully and its deferred old-pool return completes.
9. The frozen legacy batch roster and the confirmed/aborted application
   replays still return their historical results; the shared bench keeps
   exactly the expected 8 committed units.

Run:  python3 -B rollover_acceptance.py
"""
import json
import os
import select
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import AllocationError, Coordinator, Pool  # noqa: E402

BENCH_LIMIT = 12
OLD_STORAGE_LIMIT = 6
NEW_STORAGE_LIMIT = 6
BOUND_SECONDS = 2.0

ALPHA = 'alpha'
BETA = 'beta'
PIONEER = 'pioneer'
FRESH_ONE = 'roll-fresh-one'
FRESH_TWO = 'roll-fresh-two'
BATCH_ID = 'legacy-batch'
LEGACY_CANDIDATES = [
    (ALPHA, [{'bench': 4, 'storage': 4}]),
    (BETA, [{'bench': 2, 'storage': 2}]),
]
LEGACY_ROSTER = [
    (ALPHA, {'bench': 4, 'storage': 4}),
    (BETA, {'bench': 2, 'storage': 2}),
]


def open_existing(root: Path):
    pools = {
        'bench': Pool(root / 'bench.sqlite'),
        'storage': Pool(root / 'storage.sqlite'),
    }
    return Coordinator(root / 'coordinator.sqlite', pools), pools


def run_worker(mode: str, root: Path, *args: str):
    cmd = [sys.executable, '-B', str(PROJECT / 'rollover_acceptance.py'),
           'worker', mode, str(root), *args]
    return subprocess.Popen(cmd, cwd=str(PROJECT), stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, bufsize=1)


def wait_for_line(process, prefix: str, timeout: float = BOUND_SECONDS):
    """Read one ``prefix`` line, enforcing ``timeout`` on the pipe wait."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        ready, _unused, _error = select.select(
            [process.stdout], [], [], max(0.0, remaining))
        if not ready:
            if process.poll() is not None:
                err = process.stderr.read() if process.stderr else ''
                raise RuntimeError(f'worker exited early: {err}')
            continue
        line = process.stdout.readline()
        if not line:
            if process.poll() is not None:
                err = process.stderr.read() if process.stderr else ''
                raise RuntimeError(f'worker exited early: {err}')
            time.sleep(0.01)
            continue
        line = line.strip()
        if line.startswith(prefix):
            return line[len(prefix):]
    raise TimeoutError(f'timed out waiting for {prefix}')


# ---------------------------------------------------------------------------
# Worker modes (fresh interpreter processes)
# ---------------------------------------------------------------------------

def worker_move_hold(root: Path, identity: str) -> None:
    """Migrate one identity and block inside the first confirmation notice."""
    coordinator, _pools = open_existing(root)
    replacement = Pool(root / 'storage-new.sqlite')
    started = time.perf_counter()

    def notify():
        elapsed = time.perf_counter() - started
        payload = {
            'site': coordinator.storage_site(identity),
            'new_held': replacement.held(),
            'elapsed': elapsed,
        }
        print('MOVE_NOTIFY=' + json.dumps(payload, sort_keys=True), flush=True)
        # Stay inside the confirmation notification until the driver kills us.
        sys.stdin.buffer.read(1)

    result = coordinator.move_storage(identity, after_decision=notify)
    print('MOVE_RETURN=' + result, flush=True)


def worker_main(argv) -> None:
    mode = argv[0]
    root = Path(argv[1])
    if mode == 'move-hold':
        worker_move_hold(root, argv[2])
    else:
        raise SystemExit(f'unknown worker mode {mode}')


# ---------------------------------------------------------------------------
# Fault injection helpers (chmod is enforced on /tmp's normal filesystem;
# the /workspace mount is a fakeowner mount where bits do not block I/O)
# ---------------------------------------------------------------------------

def set_unwritable(path: Path, mode: int) -> None:
    for victim in path.parent.glob(path.name + '*'):
        os.chmod(victim, mode)


def restore_permissions(root: Path) -> None:
    for victim in root.glob('*.sqlite*'):
        os.chmod(victim, 0o644)


def main() -> int:
    if os.geteuid() == 0:
        print('SKIP: permission fault injection needs an unprivileged user',
              file=sys.stderr)
        return 0

    root = Path(tempfile.mkdtemp(prefix='rollover-accept-', dir='/tmp'))
    print(f'fixture root: {root}')
    bench_path = root / 'bench.sqlite'
    old_storage_path = root / 'storage.sqlite'
    new_storage_path = root / 'storage-new.sqlite'
    coordinator_path = root / 'coordinator.sqlite'

    bench = Pool.initialize(bench_path, BENCH_LIMIT)
    old_storage = Pool.initialize(old_storage_path, OLD_STORAGE_LIMIT)
    new_storage = Pool.initialize(new_storage_path, NEW_STORAGE_LIMIT)
    # This coordinator instance is opened BEFORE the rollover is enabled and
    # is reused for the concurrent 1/1 submissions later.
    coordinator, pools = Coordinator(
        coordinator_path,
        {'bench': bench, 'storage': old_storage}), {
        'bench': bench, 'storage': old_storage}

    # Step 1: the legacy batch already carries alpha 4/4 and beta 2/2.
    roster = coordinator.admit_batch(BATCH_ID, LEGACY_CANDIDATES)
    assert roster == LEGACY_ROSTER, roster
    assert old_storage.held() == {'committed': 6}, old_storage.held()
    assert bench.held() == {'committed': 6}, bench.held()
    print('1. legacy batch confirmed on the original pools: '
          'alpha=4/4, beta=2/2 (old storage 6/6, bench 6/12)')

    # Step 2: enable the rollover; same pool re-send succeeds, another pool
    # and illegal input are refused without changing the binding.
    assert coordinator.begin_storage_rollover(new_storage) is None
    assert coordinator.begin_storage_rollover(Pool(new_storage_path)) is None
    other_pool = Pool.initialize(root / 'storage-other.sqlite', NEW_STORAGE_LIMIT)
    try:
        coordinator.begin_storage_rollover(other_pool)
    except AllocationError as exc:
        print(f'2. rollover enabled; a second replacement is refused: {exc}')
    else:
        raise AssertionError('a different replacement pool was accepted')
    try:
        coordinator.begin_storage_rollover('not-a-pool')  # type: ignore[arg-type]
    except AllocationError:
        pass
    else:
        raise AssertionError('non-Pool replacement was accepted')

    # Step 3: the first new experiment uses the replacement via the old
    # long-lived coordinator instance.
    assert coordinator.reserve(PIONEER, {'bench': 1, 'storage': 1}) == 'committed'
    assert Pool(new_storage_path).held() == {'committed': 1}
    assert Pool(old_storage_path).held() == {'committed': 6}
    assert coordinator.storage_site(PIONEER) == 'replacement'
    print('3. pioneer 1/1 committed to the replacement pool (new=1/6, '
          'old unchanged=6/6)')

    # Step 4: old storage becomes unwritable; migrate alpha in a subprocess
    # whose confirmation notification blocks.
    set_unwritable(old_storage_path, 0o444)
    move_proc = run_worker('move-hold', root, ALPHA)
    try:
        wait_started = time.monotonic()
        marker = wait_for_line(move_proc, 'MOVE_NOTIFY=', BOUND_SECONDS)
        wait_elapsed = time.monotonic() - wait_started
        notice = json.loads(marker)
        assert wait_elapsed < BOUND_SECONDS, f'notification wait {wait_elapsed:.3f}s'
        assert notice['elapsed'] < BOUND_SECONDS, notice
        assert notice['site'] == 'replacement', notice
        assert notice['new_held'] == {'committed': 5}, notice
        print(f'4. alpha migration confirmed and notified in '
              f'worker {notice["elapsed"] * 1000:.0f}ms / driver wait '
              f'{wait_elapsed * 1000:.0f}ms (limit {BOUND_SECONDS:.0f}s); '
              f'site=replacement, new held={notice["new_held"]}')

        # Step 5: the blocked notifier must not stall another caller.  The
        # driver uses the coordinator instance opened before rollover.
        reserve_started = time.perf_counter()
        first = coordinator.reserve(FRESH_ONE, {'bench': 1, 'storage': 1})
        second = coordinator.reserve(FRESH_TWO, {'bench': 1, 'storage': 1})
        reserve_elapsed = time.perf_counter() - reserve_started
        assert (first, second) == ('committed', 'aborted'), (first, second)
        assert reserve_elapsed < BOUND_SECONDS, \
            f'two reserves took {reserve_elapsed:.3f}s'
        assert coordinator.storage_site(ALPHA) == 'replacement'
        assert Pool(new_storage_path).held() == {'committed': 6}
        # bench is shared by every experiment: alpha 4 + beta 2 + pioneer 1 +
        # fresh-one 1 = 8 committed (fresh-two's bench half was aborted).
        assert Pool(bench_path).held() == {'committed': 8}
        print(f'5. concurrent two 1/1 submissions: {first}, {second} in '
              f'{reserve_elapsed * 1000:.1f}ms (limit {BOUND_SECONDS:.0f}s); '
              f'alpha now queries as replacement; new storage is 6/6; '
              f'shared bench is 8/12')
    finally:
        if move_proc.poll() is None:
            move_proc.kill()
            move_proc.wait(timeout=5)
        if move_proc.stdin is not None:
            try:
                move_proc.stdin.close()
            except OSError:
                pass
    assert move_proc.returncode < 0, move_proc.returncode
    print(f'6. blocked migration process terminated with signal '
          f'{move_proc.returncode}; the confirmed move survives')

    # Step 7: restore the old pool and reopen the ledger; recover completes
    # alpha's deferred return to the original pool.
    restore_permissions(root)
    reopened, reopened_pools = open_existing(root)
    assert reopened.recover() == {}
    assert reopened.recover() == {}
    assert reopened_pools['storage'].held() == {'committed': 2}, \
        reopened_pools['storage'].held()
    assert Pool(new_storage_path).held() == {'committed': 6}
    assert reopened.storage_site(ALPHA) == 'replacement'
    assert reopened.storage_site(BETA) == 'original'
    print('7. reopen + repeated recover: original pool now holds only '
          f'beta=2 ({reopened_pools["storage"].held()}); replacement stays 6/6')

    # Step 8: beta cannot fit in the full replacement: blocked, no change.
    outcome = reopened.move_storage(BETA)
    assert outcome == 'blocked', outcome
    assert reopened.storage_site(BETA) == 'original'
    assert reopened_pools['storage'].held() == {'committed': 2}
    assert Pool(new_storage_path).held() == {'committed': 6}
    print('8. move_storage(beta) returned blocked; attribution and both '
          'pool usages unchanged')

    # Step 9: revoke alpha (voucher for the shared bench batch) and recover:
    # the cancellation return targets the current site (replacement), which
    # frees alpha's 4; beta then migrates and its old-pool return completes.
    voucher = reopened.cancel(ALPHA)
    assert isinstance(voucher, str) and voucher.startswith('vch-')
    assert reopened.recover() == {}
    assert Pool(new_storage_path).held() == {'committed': 2}, \
        Pool(new_storage_path).held()
    assert reopened.storage_site(ALPHA) is None  # revoked allocation
    assert reopened.move_storage(BETA) == 'moved'
    assert reopened.storage_site(BETA) == 'replacement'
    assert reopened.recover() == {}
    assert reopened.recover() == {}
    assert reopened_pools['storage'].held() == {}, reopened_pools['storage'].held()
    assert Pool(new_storage_path).held() == {'committed': 4}, \
        Pool(new_storage_path).held()
    assert reopened.cancel(ALPHA) == voucher  # stable voucher replay
    print('9. cancel(alpha) issued the stable bench voucher; recover returned '
          'its quota from the replacement; beta moved (new=4/6) and the old '
          'pool is empty; repeated recover is a no-op')

    # Step 10: the original batch roster and every confirmed application
    # still re-send their frozen historical results.
    assert reopened.admit_batch(BATCH_ID, LEGACY_CANDIDATES) == LEGACY_ROSTER
    assert reopened.reserve(ALPHA, {'bench': 4, 'storage': 4}) == 'committed'
    assert reopened.reserve(BETA, {'bench': 2, 'storage': 2}) == 'committed'
    assert reopened.reserve(PIONEER, {'bench': 1, 'storage': 1}) == 'committed'
    assert reopened.reserve(FRESH_ONE, {'bench': 1, 'storage': 1}) == 'committed'
    assert reopened.reserve(FRESH_TWO, {'bench': 1, 'storage': 1}) == 'aborted'
    assert reopened_pools['bench'].held() == {'committed': 8}, \
        reopened_pools['bench'].held()
    print('10. legacy batch roster re-sent unchanged; alpha/beta/pioneer/'
          'fresh-one replay committed and fresh-two replays aborted; shared '
          f'bench held={reopened_pools["bench"].held()} (limit {BENCH_LIMIT})')

    print('\nROLLOVER ACCEPTANCE PASSED')
    print(f'root={root}')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'worker':
        worker_main(sys.argv[2:])
    else:
        raise SystemExit(main())
