#!/usr/bin/env python3
"""End-to-end acceptance for cancelled two-pool allocations and bench handoff.

Mirrors the task's acceptance scenario:

1. Two capacity-5 pools; complete ``bench=4, storage=3``.
2. Make storage unwritable, cancel the original allocation inside a real
   coordinator subprocess, obtain the voucher within one second, then kill
   that coordinator process.
3. With the coordinator and storage databases inaccessible, a freshly opened
   bench rejects an altered/forged voucher and two experiments contend for the
   original voucher: exactly one starts, bench stays at exactly 4 units.
4. A reopened bench replays the winning identity successfully.
5. Restore the other two databases; ``recover()`` completes the storage return.
   The winning identity's ``reserve(bench=4, storage=1)`` is rejected with
   occupancy unchanged; another identity uses the remaining bench and the
   returned storage capacity.
6. Repeated cancel/recover neither changes the successor experiment nor the
   new storage occupancy.

Run:  python3 -B acceptance.py
"""
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import AllocationError, Pool  # noqa: E402
from scenario import open_system  # noqa: E402

ORIGIN = 'orig-exp'
WINNER_A = 'next-alpha'
WINNER_B = 'next-beta'
NEWCOMER = 'other-exp'


# ---------------------------------------------------------------------------
# Worker modes (run in fresh interpreter processes)
# ---------------------------------------------------------------------------

def worker_cancel_hold(root: Path, identity: str) -> None:
    coordinator, _pools = open_system(root)
    started = time.perf_counter()
    voucher = coordinator.cancel(identity)
    elapsed = time.perf_counter() - started
    print(f'VOUCHER={voucher}', flush=True)
    print(f'CANCEL_SECONDS={elapsed:.6f}', flush=True)
    sys.stdin.buffer.read(1)  # stay alive until the driver kills us


def worker_tamper(root: Path, voucher: str) -> None:
    bench = Pool(root / 'bench.sqlite')
    # Prove the other two databases are genuinely unreachable from here.
    for name in ('coordinator.sqlite', 'storage.sqlite'):
        try:
            with closing(sqlite3.connect(root / name, timeout=1)) as conn:
                conn.execute('SELECT 1').fetchone()
        except Exception:
            continue
        raise SystemExit(f'expected {name} to be inaccessible')
    altered = voucher[:-1] + ('A' if voucher[-1] != 'A' else 'B')
    for label, slip in (('altered', altered), ('forged', 'vch-' + '0' * 40)):
        try:
            bench.start_bench('probe-' + label, slip)
        except AllocationError:
            continue
        raise SystemExit(f'tampered/forged voucher ({label}) was accepted')
    held = bench.held()
    assert sum(held.values()) == 4, held
    print('TAMPER_REJECTED', json.dumps({'held': held}), flush=True)


def worker_contend(root: Path, voucher: str) -> None:
    import threading
    bench = Pool(root / 'bench.sqlite')
    outcomes = {}
    barrier = threading.Barrier(2, timeout=5)

    def claim(identity):
        barrier.wait()
        try:
            outcomes[identity] = bench.start_bench(identity, voucher)
        except AllocationError as exc:
            outcomes[identity] = 'AllocationError:' + str(exc)

    threads = [threading.Thread(target=claim, args=(WINNER_A,)),
               threading.Thread(target=claim, args=(WINNER_B,))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive(), 'contender hung'
    held = bench.held()
    print('CONTEND=' + json.dumps({'outcomes': outcomes, 'held': held}, sort_keys=True),
          flush=True)


def worker_replay(root: Path, winner: str, voucher: str) -> None:
    bench = Pool(root / 'bench.sqlite')  # brand new Pool / connection set
    result = bench.start_bench(winner, voucher)
    print('REPLAY=' + result, flush=True)


def run_worker(mode, root: Path, *args, input_byte=None):
    cmd = [sys.executable, '-B', str(PROJECT / 'acceptance.py'), 'worker', mode,
           str(root), *args]
    return subprocess.Popen(cmd, cwd=str(PROJECT), stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            text=True)


def worker_main(argv):
    mode = argv[0]
    root = Path(argv[1])
    if mode == 'cancel-hold':
        worker_cancel_hold(root, argv[2])
    elif mode == 'tamper':
        worker_tamper(root, argv[2])
    elif mode == 'contend':
        worker_contend(root, argv[2])
    elif mode == 'replay':
        worker_replay(root, argv[2], argv[3])
    else:
        raise SystemExit(f'unknown worker mode {mode}')


# ---------------------------------------------------------------------------
# Fault injection helpers
# ---------------------------------------------------------------------------

def set_unwritable(path: Path, mode: int) -> None:
    for victim in path.parent.glob(path.name + '*'):
        os.chmod(victim, mode)


def restore_permissions(root: Path) -> None:
    for victim in root.glob('*.sqlite*'):
        os.chmod(victim, 0o644)


def read_stdout_line(process, prefix, timeout=10):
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


def main() -> int:
    if os.geteuid() == 0:
        print('SKIP: permission fault injection needs an unprivileged user', file=sys.stderr)
        return 0
    # Use /tmp (a normal enforcing filesystem): /workspace is a fakeowner
    # mount in this container where chmod bits do not block open()/write().
    root = Path(tempfile.mkdtemp(prefix='bench-handoff-'))
    print(f'fixture root: {root}')

    bench_path = root / 'bench.sqlite'
    storage_path = root / 'storage.sqlite'
    coordinator_path = root / 'coordinator.sqlite'

    # Step 1: complete bench=4, storage=3 on two capacity-5 pools.
    coordinator, pools = open_system(root, create=True)
    assert coordinator.reserve(ORIGIN, {'bench': 4, 'storage': 3}) == 'committed'
    assert pools['bench'].held() == {'committed': 4}
    assert pools['storage'].held() == {'committed': 3}
    print('1. initial allocation committed: bench=4 storage=3')

    # Step 2: storage becomes unwritable; cancel in a real coordinator process.
    set_unwritable(storage_path, 0o444)
    proc = run_worker('cancel-hold', root, ORIGIN)
    try:
        voucher = read_stdout_line(proc, 'VOUCHER=')
        cancel_seconds = float(read_stdout_line(proc, 'CANCEL_SECONDS='))
        assert isinstance(voucher, str) and voucher, 'empty voucher'
        assert cancel_seconds < 1.0, f'cancel took {cancel_seconds:.3f}s'
        print(f'2. cancel returned voucher in {cancel_seconds*1000:.1f}ms (limit 1000ms)')
    finally:
        proc.kill()
        proc.wait(timeout=5)
    # The coordinator process is terminated right after issuing the slip.
    assert proc.returncode == -9 or proc.returncode == -15 or proc.returncode < 0

    # Step 3: also make coordinator + storage inaccessible; reopen bench only.
    set_unwritable(coordinator_path, 0o000)
    set_unwritable(storage_path, 0o000)

    tamper = subprocess.run(
        [sys.executable, '-B', str(PROJECT / 'acceptance.py'), 'worker', 'tamper',
         str(root), voucher],
        cwd=str(PROJECT), capture_output=True, text=True, timeout=20)
    assert tamper.returncode == 0, tamper.stderr + tamper.stdout
    assert 'TAMPER_REJECTED' in tamper.stdout
    print('3. reopened bench rejected altered and forged vouchers:',
          tamper.stdout.strip().splitlines()[-1])

    contend = subprocess.run(
        [sys.executable, '-B', str(PROJECT / 'acceptance.py'), 'worker', 'contend',
         str(root), voucher],
        cwd=str(PROJECT), capture_output=True, text=True, timeout=20)
    assert contend.returncode == 0, contend.stderr + contend.stdout
    payload = [line for line in contend.stdout.splitlines() if line.startswith('CONTEND=')][0]
    data = json.loads(payload[len('CONTEND='):])
    outcomes = data['outcomes']
    successes = [identity for identity, result in outcomes.items() if result == 'started']
    failures = [identity for identity, result in outcomes.items()
                if isinstance(result, str) and result.startswith('AllocationError:')]
    assert len(successes) == 1, outcomes
    assert len(failures) == 1, outcomes
    winner = successes[0]
    assert set(data['held'].values()) == {4}, data['held']
    assert sum(data['held'].values()) == 4
    print(f'4. contention resolved: winner={winner}, loser={failures[0]}, '
          f'bench held={data["held"]}')

    # Step 4: a fresh bench process replays the winner with the same slip.
    replay = subprocess.run(
        [sys.executable, '-B', str(PROJECT / 'acceptance.py'), 'worker', 'replay',
         str(root), winner, voucher],
        cwd=str(PROJECT), capture_output=True, text=True, timeout=20)
    assert replay.returncode == 0, replay.stderr + replay.stdout
    assert 'REPLAY=started' in replay.stdout, replay.stdout + replay.stderr
    print('5. winner replay in a reopened bench returned started')

    # Step 5: restore both other databases and recover the storage return.
    restore_permissions(root)
    coordinator, pools = open_system(root)
    recovered = coordinator.recover()
    assert recovered == {}, recovered
    assert pools['storage'].held() == {}, pools['storage'].held()
    assert pools['bench'].held() == {'committed': 4}, pools['bench'].held()
    print('6. recover completed the deferred storage return: storage held={}')

    # Step 6: the winning identity cannot reserve, even with bench=4.
    try:
        coordinator.reserve(winner, {'bench': 4, 'storage': 1})
    except AllocationError as exc:
        print(f'7. reserve({winner}, bench=4, storage=1) rejected: {exc}')
    else:
        raise AssertionError('winner reserve was not rejected')
    assert pools['bench'].held() == {'committed': 4}
    assert pools['storage'].held() == {}
    with closing(sqlite3.connect(coordinator_path)) as conn:
        assert conn.execute('SELECT count(*) FROM decision WHERE id=?', (winner,)).fetchone()[0] == 0

    # Step 7: another identity takes the remaining bench unit and returned storage.
    assert coordinator.reserve(NEWCOMER, {'bench': 1, 'storage': 5}) == 'committed'
    assert pools['bench'].held() == {'committed': 5}
    assert pools['storage'].held() == {'committed': 5}
    print('8. newcomer allocated bench=1 (remaining) and storage=5 (returned)')

    # Step 8: repeated cancel/recover must be stable and must not touch the
    # successor experiment or the new storage occupancy.
    assert coordinator.cancel(ORIGIN) == voucher
    assert coordinator.recover() == {}
    assert Pool(bench_path).start_bench(winner, voucher) == 'started'
    assert pools['bench'].held() == {'committed': 5}
    assert pools['storage'].held() == {'committed': 5}
    with closing(sqlite3.connect(coordinator_path)) as conn:
        rows = conn.execute('SELECT id, voucher, storage_released FROM cancellation').fetchall()
        assert rows == [(ORIGIN, voucher, 1)], rows
    with closing(sqlite3.connect(bench_path)) as conn:
        slip = conn.execute('SELECT state, recipient, units FROM voucher WHERE token=?',
                            (voucher,)).fetchone()
        assert slip == ('used', winner, 4), slip
        bench_rows = dict((row[0], (row[1], row[2]))
                          for row in conn.execute('SELECT id, units, state FROM allocation'))
    assert bench_rows[ORIGIN] == (4, 'committed') and bench_rows[NEWCOMER] == (1, 'committed')
    with closing(sqlite3.connect(storage_path)) as conn:
        storage_rows = dict((row[0], (row[1], row[2]))
                            for row in conn.execute('SELECT id, units, state FROM allocation'))
    assert storage_rows[ORIGIN] == (3, 'aborted')
    assert storage_rows[NEWCOMER] == (5, 'committed')
    print('9. repeated cancel/recover idempotent; successor and new occupancy intact')

    print('\nACCEPTANCE PASSED')
    print(f'root={root}')
    return 0


if __name__ == '__main__':
    if len(sys.argv) >= 2 and sys.argv[1] == 'worker':
        worker_main(sys.argv[2:])
    else:
        raise SystemExit(main())
