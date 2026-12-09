from pathlib import Path
from tempfile import TemporaryDirectory

from scenario import PLAN, suspended, open_system

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    _, pools = open_system(root, create=True)
    with suspended(root) as child:
        before = {name: pool.held() for name, pool in pools.items()}
        assert before == {'bench': {'prepared': 2}, 'storage': {'prepared': 3}}
        child.kill()
        assert child.wait(timeout=4) == -9
        print(f'Coordinator stopped after deciding: {before}')
    coordinator, pools = open_system(root)
    assert coordinator.recover() == {'trial': 'committed'}
    after = {name: pool.held() for name, pool in pools.items()}
    assert after == {'bench': {'committed': 2}, 'storage': {'committed': 3}}
    assert coordinator.reserve('another', PLAN) == 'aborted'
    assert {name: pool.held() for name, pool in pools.items()} == after
    print(f'Reopened and completed: {after}; rejected new allocation released its preparation')
