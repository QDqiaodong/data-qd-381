#!/usr/bin/env python3
"""End-to-end acceptance for sealing a cycle prefix and reclaiming its history.

Mirrors the task scenario on two capacity-64 pools:

1. Keep a confirmed two-pool allocation, a confirmed non-empty batch and a
   valid bench handoff voucher from the ``spring-`` cycle, then record 4096
   long empty batch requests and 4096 failed allocations so the business
   directory exceeds 8 MiB.
2. Seal ``spring-``.  A blocked progress notification holds the reclaim
   caller; the old failed identity and a new batch carrying it are rejected,
   and eight fresh 1/1 submissions all commit inside two seconds.
3. SIGKILL the reclaim process, reopen and retry.  The eight reservations
   replay their plans, the old failed identity stays retired, the kept
   allocation can still be cancelled, and the non-empty batch still resends.
4. With only the bench database reachable, the old (sealed) recipient cannot
   claim the retained voucher while an unsealed one can.
5. After reclaim, every ordinary file in the business directory (logs and
   maintenance scratch files included) totals under 2 MiB.  Another prefix
   still reports ``aborted`` for a plain capacity rejection.

Run:  python3 -B seal_acceptance.py
"""
import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import (  # noqa: E402
    Coordinator, Pool, RetiredIdentity,
)

PREFIX = 'spring-'
BATCH_KEEP = 'other-keep-batch'
BATCH_EMPTY = 'spring-empty-batch'
KEEP_ID = 'spring-keep'
KEEP_PLAN = {'bench': 2, 'storage': 3}
NONEMPTY_PLAN = {'bench': 1, 'storage': 1}
DEAD_PLAN = {'bench': 65, 'storage': 65}
LIMIT = 64
BOUND_SECONDS = 2.0
SIZE_LIMIT = 2 << 20


def open_existing(root: Path):
    pools = {'bench': Pool(root / 'bench.sqlite'),
             'storage': Pool(root / 'storage.sqlite')}
    return Coordinator(root / 'coordinator.sqlite', pools), pools


def read_stdout_line(process, prefix, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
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


def run_worker(mode, root: Path, *args):
    cmd = [sys.executable, '-B', str(PROJECT / 'seal_acceptance.py'),
           'worker', mode, str(root), *args]
    return subprocess.Popen(cmd, cwd=str(PROJECT), stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True, bufsize=1)


# ---------------------------------------------------------------------------
# Worker modes (fresh interpreter processes)
# ---------------------------------------------------------------------------

def worker_reclaim_hold(root: Path) -> None:
    coordinator, _pools = open_existing(root)

    def progress():
        print('PROGRESS', flush=True)
        sys.stdin.buffer.read(1)   # block until the driver kills us

    coordinator.reclaim_prefix(PREFIX, on_progress=progress)
    print('DONE', flush=True)


def worker_reserves(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    started = time.perf_counter()
    outcomes = []
    for index in range(8):
        outcomes.append(
            coordinator.reserve(f'next-{index}', {'bench': 1, 'storage': 1}))
    elapsed = time.perf_counter() - started
    print('OUTCOMES=' + json.dumps(outcomes), flush=True)
    print(f'ELAPSED={elapsed:.6f}', flush=True)


def worker_replay(root: Path, identities: str, plan_json: str) -> None:
    coordinator, _pools = open_existing(root)
    plan = json.loads(plan_json)
    results = [coordinator.reserve(identity, plan)
               for identity in json.loads(identities)]
    print('REPLAY=' + json.dumps(results), flush=True)


def worker_retired(root: Path) -> None:
    coordinator, _pools = open_existing(root)
    try:
        coordinator.reserve('spring-late', {'bench': 1, 'storage': 1})
    except RetiredIdentity:
        pass
    else:
        raise SystemExit('sealed identity was accepted')
    try:
        coordinator.admit_batch('spring-late-batch',
                                [('spring-late', [{'bench': 1, 'storage': 1}])])
    except RetiredIdentity:
        pass
    else:
        raise SystemExit('sealed batch was accepted')
    print('RETIRED', flush=True)


def worker_bench_only(root: Path, voucher: str, retire_dir: str) -> None:
    bench_dir = Path(retire_dir)
    shutil.copy(root / 'bench.sqlite', bench_dir / 'bench.sqlite')
    bench = Pool(bench_dir / 'bench.sqlite')
    try:
        bench.start_bench('spring-handoff', voucher)
    except RetiredIdentity:
        pass
    else:
        raise SystemExit('sealed recipient claimed the voucher')
    outcome = bench.start_bench('fresh-successor', voucher)
    print('BENCH_ONLY=' + outcome, flush=True)


def worker_keep_checks(root: Path, voucher: str, nonempty_voucher: str) -> None:
    coordinator, _pools = open_existing(root)
    assert coordinator.reserve(KEEP_ID, KEEP_PLAN) == 'committed'
    assert coordinator.cancel(KEEP_ID) == voucher
    assert coordinator.cancel('spring-predecessor') == nonempty_voucher
    assert coordinator.admit_batch(
        BATCH_KEEP, [('retained-holder',
                      [{'bench': 1, 'storage': 1}])]) \
        == [('retained-holder', {'bench': 1, 'storage': 1})]
    print('KEPT_OK', flush=True)


def worker_main(argv):
    mode, root = argv[0], Path(argv[1])
    if mode == 'reclaim-hold':
        worker_reclaim_hold(root)
    elif mode == 'reserves':
        worker_reserves(root)
    elif mode == 'replay':
        worker_replay(root, argv[2], argv[3])
    elif mode == 'retired':
        worker_retired(root)
    elif mode == 'bench-only':
        worker_bench_only(root, argv[2], argv[3])
    elif mode == 'keep-checks':
        worker_keep_checks(root, argv[2], argv[3])
    else:
        raise SystemExit(f'unknown worker mode {mode}')


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------

def directory_size(root: Path):
    return sum(path.stat().st_size for path in root.iterdir() if path.is_file())


def main() -> int:
    root = Path(tempfile.mkdtemp(prefix='seal-accept-'))
    print(f'fixture root: {root}')
    pools = {'bench': Pool.initialize(root / 'bench.sqlite', LIMIT),
             'storage': Pool.initialize(root / 'storage.sqlite', LIMIT)}
    coordinator = Coordinator(root / 'coordinator.sqlite', pools)

    # Step 1: retained confirmed work from the cycle.
    assert coordinator.reserve(KEEP_ID, KEEP_PLAN) == 'committed'
    keep_voucher = coordinator.cancel(KEEP_ID)
    # A handoff voucher consumed by a successor inside the cycle: the
    # predecessor's batch stays non-empty and bound to the voucher.
    assert coordinator.reserve('spring-predecessor',
                               {'bench': 2, 'storage': 2}) == 'committed'
    nonempty_voucher = coordinator.cancel('spring-predecessor')
    assert pools['bench'].start_bench('spring-predecessor-successor',
                                      nonempty_voucher) == 'started'
    # A confirmed non-empty batch from an unsealed cycle that must survive.
    assert coordinator.admit_batch(
        BATCH_KEEP, [('retained-holder',
                      [{'bench': 1, 'storage': 1}])]) \
        == [('retained-holder', {'bench': 1, 'storage': 1})]
    # A sealed failed allocation and one sealed empty batch.
    assert coordinator.reserve('spring-dead', DEAD_PLAN) == 'aborted'
    big = {'bench': 65, 'storage': 65}
    assert coordinator.admit_batch(BATCH_EMPTY, [('spring-dead-2', [big])]) == []
    # 4096 long empty batch requests and 4096 failed allocations.
    long_plans = [{'bench': 10 ** 6 - offset, 'storage': 10 ** 6 - offset}
                  for offset in range(3)]
    for index in range(4096):
        assert coordinator.reserve(f'spring-fail-{index:05d}',
                                   {'bench': 65, 'storage': 65}) == 'aborted'
        candidates = [(f'cycle-cand-{index:05d}-{member:02d}', long_plans)
                      for member in range(12)]
        coordinator.admit_batch(f'spring-long-{index:05d}', candidates)
    assert directory_size(root) > 8 << 20, directory_size(root)
    print('1. retained allocation/voucher and non-empty batch; bulk failed '
          f'history is {directory_size(root) / 2**20:.1f} MiB')

    # Step 2: seal and block the reclaim inside its progress notification.
    assert coordinator.seal_prefix(PREFIX) is None
    assert coordinator.seal_prefix(PREFIX) is None
    try:
        coordinator.reserve('spring-dead-now', {'bench': 1, 'storage': 1})
    except RetiredIdentity:
        pass
    else:
        raise SystemExit('new sealed reserve was accepted')
    print('2. spring- sealed; a new matching reserve is RetiredIdentity')

    reclaim = run_worker('reclaim-hold', root)
    try:
        read_stdout_line(reclaim, 'PROGRESS')
        probe = run_worker('reserves', root)
        outcomes = json.loads(read_stdout_line(probe, 'OUTCOMES='))
        elapsed = float(read_stdout_line(probe, 'ELAPSED='))
        probe.wait(timeout=30)
        assert outcomes == ['committed'] * 8, outcomes
        assert elapsed <= BOUND_SECONDS, elapsed
        print(f'3. while reclaim blocks, eight fresh 1/1 reserves all commit '
              f'in {elapsed*1000:.0f}ms (bound {BOUND_SECONDS}s)')

        retired_probe = run_worker('retired', root)
        retired_probe.wait(timeout=30)
        assert retired_probe.returncode == 0, retired_probe.stderr.read()
        print('4. old failed identity and new matching batch are refused')
    finally:
        if reclaim.poll() is None:
            reclaim.kill()
            reclaim.wait(timeout=5)
        if reclaim.stdin is not None:
            try:
                reclaim.stdin.close()
            except OSError:
                pass
    assert reclaim.returncode < 0, reclaim.returncode
    print('5. reclaim process killed inside the notification')

    # Step 3: reopen and retry; prior business results stay valid.
    coordinator, pools = open_existing(root)
    assert coordinator.reclaim_prefix(PREFIX) is None
    replay = run_worker('replay', root,
                        json.dumps([f'next-{i}' for i in range(8)]),
                        json.dumps({'bench': 1, 'storage': 1}))
    replay.wait(timeout=30)
    assert replay.returncode == 0, replay.stderr.read()
    results = json.loads(read_stdout_line(replay, 'REPLAY='))
    assert results == ['committed'] * 8, results
    print('6. after reopen + retry the eight reservations replay as committed')

    kept = run_worker('keep-checks', root, keep_voucher, nonempty_voucher)
    kept.wait(timeout=30)
    assert kept.returncode == 0, kept.stderr.read()
    print('7. the kept allocation still replays and cancels under the same '
          'voucher; the non-empty batch still resends')

    with_old = run_worker('retired', root)
    with_old.wait(timeout=30)
    assert with_old.returncode == 0, with_old.stderr.read()
    print('8. new sealed work stays refused after the killed reclaim + retry')

    # Step 4: bench-only enforcement of the sealed prefix.
    bench_dir = Path(tempfile.mkdtemp(prefix='seal-bench-'))
    bench_probe = run_worker('bench-only', root, keep_voucher, str(bench_dir))
    bench_probe.wait(timeout=30)
    assert bench_probe.returncode == 0, bench_probe.stderr.read()
    assert read_stdout_line(bench_probe, 'BENCH_ONLY=') == 'started'
    print('9. bench-only: the sealed recipient is refused, an unsealed one '
          'starts')

    # Step 5: directory size and other-prefix behaviour.
    sizes = {path.name: path.stat().st_size
             for path in root.iterdir() if path.is_file()}
    total = sum(sizes.values())
    assert total < SIZE_LIMIT, sizes
    print(f'10. business directory after reclaim: {total} bytes '
          f'({total / 2**20:.2f} MiB) across {sorted(sizes)}')
    assert coordinator.reserve('other-reject', {'bench': 65,
                                                'storage': 65}) == 'aborted'
    print('11. another prefix still returns aborted on a plain capacity '
          'rejection')

    print('\nSEAL ACCEPTANCE PASSED')
    print(f'root={root}')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'worker':
        worker_main(sys.argv[2:])
    else:
        raise SystemExit(main())
