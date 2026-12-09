from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest

from capacity import AllocationError
from scenario import PLAN, suspended, open_system


class CoordinatorTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.coordinator, self.pools = open_system(self.root, create=True)

    def test_restart_completes_durable_decision(self):
        with suspended(self.root) as child:
            self.assertEqual(self.pools['bench'].held(), {'prepared': 2})
            self.assertEqual(self.pools['storage'].held(), {'prepared': 3})
            child.kill()
            self.assertEqual(child.wait(timeout=4), -9)
        coordinator, pools = open_system(self.root)
        self.assertEqual(coordinator.recover(), {'trial': 'committed'})
        self.assertEqual((pools['bench'].held(), pools['storage'].held()), ({'committed': 2}, {'committed': 3}))
        self.assertEqual(coordinator.reserve('trial', PLAN), 'committed')
        self.assertEqual(coordinator.recover(), {})

    def test_restart_aborts_a_preparation_without_a_decision(self):
        with suspended(self.root, 'prepared') as child:
            self.assertEqual(self.pools['bench'].held(), {'prepared': 2})
            self.assertEqual(self.pools['storage'].held(), {})
            child.kill()
            self.assertEqual(child.wait(timeout=4), -9)
        coordinator, pools = open_system(self.root)
        self.assertEqual(coordinator.recover(), {'trial': 'aborted'})
        self.assertEqual((pools['bench'].held(), pools['storage'].held()), ({}, {}))
        self.assertEqual(coordinator.reserve('trial', PLAN), 'aborted')

    def test_capacity_rejection_releases_both_sides(self):
        self.assertEqual(self.coordinator.reserve('first', PLAN), 'committed')
        self.assertEqual(self.coordinator.reserve('limit', PLAN), 'aborted')
        self.assertEqual((self.pools['bench'].held(), self.pools['storage'].held()), ({'committed': 2}, {'committed': 3}))
        with self.assertRaisesRegex(AllocationError, 'other quantities'):
            self.coordinator.reserve('limit', {'bench': 1, 'storage': 1})

    def test_cross_instance_contenders_cannot_overallocate(self):
        gate = Barrier(2, timeout=4)

        def reserve(identity):
            coordinator, _ = open_system(self.root)
            gate.wait()
            return coordinator.reserve(identity, PLAN)

        with ThreadPoolExecutor(2) as workers:
            observed = list(workers.map(reserve, ('first', 'second')))
        self.assertCountEqual(observed, ('aborted', 'committed'))
        self.assertEqual((self.pools['bench'].held(), self.pools['storage'].held()), ({'committed': 2}, {'committed': 3}))
