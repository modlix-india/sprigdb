"""connect(seeds=...)'s cluster cache: a cluster that is slow to connect holds up only connections with its own key
(review18 smarttp 1). No server needed: the cluster class is replaced by a slow fake."""

import threading
import time
import unittest

import sprigdb


class _FakeCluster:
    made = []

    def __init__(self, seeds, *args):
        if "slow" in seeds[0]:
            time.sleep(1.0)
        _FakeCluster.made.append(seeds[0])

    def connection(self, database, autocommit):
        return ("connection", database)

    def close(self):
        pass


class ClusterCacheTest(unittest.TestCase):
    def setUp(self):
        self.real = sprigdb.Cluster
        sprigdb.Cluster = _FakeCluster
        sprigdb.close_clusters()
        _FakeCluster.made = []

    def tearDown(self):
        sprigdb.Cluster = self.real
        sprigdb.close_clusters()

    def test_a_slow_cluster_holds_up_only_its_own_key(self):
        slow = threading.Thread(target=lambda: sprigdb.connect(seeds=["slow:1"], user="a"))
        slow.start()
        time.sleep(0.1)
        t0 = time.monotonic()
        sprigdb.connect(seeds=["fast:1"], user="a")
        took = time.monotonic() - t0
        slow.join()
        self.assertLess(took, 0.5, "another key's connect waited %.2f s behind a slow cluster" % took)

    def test_one_cluster_per_key_when_connected_at_once(self):
        ts = [threading.Thread(target=lambda: sprigdb.connect(seeds=["slow:2"], user="a")) for _ in range(4)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(_FakeCluster.made, ["slow:2"])


if __name__ == "__main__":
    unittest.main()
