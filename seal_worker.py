"""Reclaim worker: blocks inside the first progress notification until killed."""
import sys
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT))

from capacity import Coordinator, Pool  # noqa: E402


def main(root):
    pools = {'bench': Pool(root / 'bench.sqlite'),
             'storage': Pool(root / 'storage.sqlite')}
    coordinator = Coordinator(root / 'coordinator.sqlite', pools)

    def notify():
        print('CALLBACK', flush=True)
        sys.stdin.buffer.read(1)

    coordinator.reclaim_prefix('spring-', on_progress=notify)


if __name__ == '__main__':
    main(Path(sys.argv[1]))
