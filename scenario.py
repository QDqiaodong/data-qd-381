"""Synthetic experiment allocations and a real post-decision interruption."""
from contextlib import contextmanager
from pathlib import Path
import select
import subprocess
import sys

from capacity import Coordinator, Pool

PLAN = {'bench': 2, 'storage': 3}


def open_system(root, create=False):
    paths = {'bench': root / 'bench.sqlite', 'storage': root / 'storage.sqlite'}
    pools = {name: Pool.initialize(path, 5) if create else Pool(path) for name, path in paths.items()}
    return Coordinator(root / 'coordinator.sqlite', pools), pools


@contextmanager
def suspended(root, phase='committed'):
    with subprocess.Popen([sys.executable, '-B', str(Path(__file__)), str(root), phase], stdout=subprocess.PIPE,
                          stdin=subprocess.PIPE) as child:
        try:
            if not select.select([child.stdout], [], [], 5)[0] or child.stdout.readline() != (phase + '\n').encode():
                raise TimeoutError(f'coordinator did not reach {phase}')
            yield child
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=4)


def hold(state):
    print(state, flush=True)
    sys.stdin.buffer.read(1)
    raise SystemExit('fixture expected to be killed')


class PausedPool(Pool):
    def prepare(self, identity, units):
        super().prepare(identity, units)
        hold('prepared')


if __name__ == '__main__':
    coordinator, pools = open_system(Path(sys.argv[1]))
    if sys.argv[2] == 'prepared':
        coordinator.pools['bench'] = PausedPool(pools['bench'].path)
    coordinator.reserve('trial', PLAN, after_decision=hold)
