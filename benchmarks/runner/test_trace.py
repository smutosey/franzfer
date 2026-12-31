import unittest
from types import SimpleNamespace

from legacy_observe import milestones
from net_probe import FIELDS, delta
from trace_report import duration_stats, overlap, totals, union


class TraceTests(unittest.TestCase):
    def test_tcp_deltas_require_same_connections(self):
        start = dict(net_sockets=2, net_socket_set=999, net_ActiveOpens=2,
                     net_EstabResets=0, **dict.fromkeys(FIELDS, 1))
        end = dict(start, net_rx_unique_bytes=5121)
        self.assertEqual(delta(start, end)["net_rx_unique_bytes"], 5120)
        for change in (dict(net_sockets=3), dict(net_socket_set=998),
                       dict(net_ActiveOpens=3), dict(net_EstabResets=1),
                       dict(net_tx_bytes=0)):
            result = delta(start, {**end, **change})
            self.assertFalse(result["net_stable"])
            self.assertNotIn("net_rx_unique_bytes", result)

    def test_partial_and_finally_wrong(self):
        events = []
        monitor = SimpleNamespace(starts={"a": 100, "b": 101}, valid={("r", "a"): 130},
                                  expected={("r", k): dict(size=4, sha256="ok") for k in "ab"},
                                  events=events)
        def check(name, size, sha, end):
            events.append(dict(name=name, recipient="r", checked_ns=end, size=size, sha256=sha))
            return milestones(monitor)
        self.assertIsNone(check("a", 4, "ok", 130)["full_ns"])
        self.assertIsNone(check("b", 2, "wrong", 160)["full_ns"])
        wrong = check("b", 4, "wrong", 170)
        self.assertEqual((wrong["full_ns"], wrong["last_valid_ns"], wrong["last_matching"]), (70,30,1))
        monitor.valid[("r", "b")] = 185
        fixed = check("b", 4, "ok", 185)
        self.assertEqual((fixed["full_ns"], fixed["last_valid_ns"], fixed["last_matching"]), (70,85,2))
        self.assertEqual(check("a", 4, "wrong", 200)["last_matching"], 1)

    def test_concurrent_intervals(self):
        x = [(90,106),(105,110),(103,104)]
        y = [(107,116),(118,130)]
        self.assertEqual(union(x), 20)
        self.assertEqual(overlap(x,y), 3)
        self.assertEqual(totals(dict(x=x,y=y),100,120,("x","y")),dict(x=10,y=11,uncovered=2))
        self.assertEqual(duration_stats(dict(x=x))["x"],[3,5,16,16])


if __name__ == "__main__":
    unittest.main()
