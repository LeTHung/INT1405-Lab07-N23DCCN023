import unittest
from session_proxy import Cluster, Trace, SessionUnavailable, dominates, relation, rpc


class SessionTests(unittest.TestCase):
    def setUp(self):
        self.trace = Trace(verbose=False)
        self.cluster = Cluster(self.trace, delay=5)
        self.cluster.start()
        self.addCleanup(self.cluster.stop)

    def test_ryw_fetches_data_before_serving_stale_replica(self):
        user = self.cluster.session()
        user.write("S1", "name", "Alice")
        self.assertEqual(user.v_write, (1, 0, 0))
        self.assertIsNone(rpc(self.cluster.addresses["S2"], {"kind": "READ", "key": "name"})["value"])
        self.assertEqual(user.read("S2", "name")["value"], "Alice")
        self.assertEqual(user.v_read, (1, 0, 0))
        self.assertTrue(any("STALL" in line for line in self.trace.lines))
        self.assertIn("S1:1", rpc(self.cluster.addresses["S2"], {"kind": "STATUS"})["applied"])

    def test_mr_without_any_client_write(self):
        self.cluster.session().write("S1", "inbox", 5)
        reader = self.cluster.session(mode="mr")
        first = reader.read("S1", "inbox")
        second = reader.read("S3", "inbox")
        self.assertEqual(reader.v_write, (0, 0, 0))
        self.assertEqual(second["value"], 5)
        self.assertTrue(dominates(second["clock"], first["clock"]))

    def test_disabled_guarantees_allow_stale_reads(self):
        user = self.cluster.session(mode="none")
        user.write("S1", "name", "Alice")
        self.assertIsNone(user.read("S2", "name")["value"])
        reader = self.cluster.session(mode="none")
        self.assertEqual(reader.read("S1", "name")["value"], "Alice")
        self.assertIsNone(reader.read("S3", "name")["value"])

    def test_missing_origin_blocks_instead_of_returning_stale_data(self):
        user = self.cluster.session()
        user.write("S1", "name", "Alice")
        self.cluster.stop_server("S1")
        with self.assertRaises(SessionUnavailable):
            user.read("S2", "name")
        self.assertEqual(user.v_read, (0, 0, 0))
        self.assertEqual(rpc(self.cluster.addresses["S2"], {"kind": "STATUS"})["clock"], [0, 0, 0])

    def test_out_of_order_delivery_buffers_until_dependencies_apply(self):
        user = self.cluster.session()
        w1 = user.write("S1", "x", "a")
        w2 = user.write("S1", "x", "b")
        response = rpc(self.cluster.addresses["S2"], {"kind": "APPLY", "record": w2})
        self.assertTrue(response["buffered"])
        self.assertEqual(response["clock"], [0, 0, 0])
        rpc(self.cluster.addresses["S2"], {"kind": "APPLY", "record": w1})
        reply = rpc(self.cluster.addresses["S2"], {"kind": "READ", "key": "x"})
        self.assertEqual(reply["clock"], [2, 0, 0])
        self.assertEqual(reply["value"], "b")

    def test_incomparable_vectors_need_componentwise_validation(self):
        a = self.cluster.session().write("S1", "x", "a")
        self.cluster.session().write("S2", "y", "b")
        reader = self.cluster.session()
        reader.read("S1", "x")
        self.assertEqual(relation((1, 0, 0), (0, 1, 0)), "concurrent")
        self.assertEqual(reader.read("S2", "x")["value"], "a")
        state = rpc(self.cluster.addresses["S2"], {"kind": "STATUS"})
        self.assertEqual(state["clock"], [1, 1, 0])
        self.assertIn(a["id"], state["applied"])

    def test_background_delay_and_duplicate_delivery_do_not_invent_versions(self):
        self.cluster.session().write("S1", "name", "Alice")
        self.cluster.network.advance(4)
        self.assertEqual(rpc(self.cluster.addresses["S3"], {"kind": "STATUS"})["clock"], [0, 0, 0])
        self.cluster.network.advance(1)
        self.assertEqual(rpc(self.cluster.addresses["S3"], {"kind": "STATUS"})["clock"], [1, 0, 0])
        self.cluster.network.advance(100)
        self.assertEqual(rpc(self.cluster.addresses["S3"], {"kind": "STATUS"})["clock"], [1, 0, 0])

    def test_multireplica_write_dependencies_and_concurrent_convergence(self):
        user = self.cluster.session()
        user.write("S1", "x", "a")
        last = user.write("S2", "x", "b")
        self.assertEqual(last["vector"], [1, 1, 0])
        self.cluster.session().write("S3", "x", "c")
        self.cluster.network.advance(5)
        values = [rpc(self.cluster.addresses[name], {"kind": "READ", "key": "x"})["value"] for name in ("S1", "S2", "S3")]
        self.assertEqual(values, ["b", "b", "b"])


class VectorTests(unittest.TestCase):
    def test_slide_numerical_answers(self):
        self.assertEqual(relation((2, 0, 1), (3, 1, 1)), "before")
        self.assertEqual(relation((2, 0, 1), (2, 2, 0)), "concurrent")
        self.assertFalse(dominates((4, 1, 0), (4, 2, 0)))
        self.assertTrue(dominates((5, 3, 0), (4, 2, 0)))

    def test_invalid_dimension_rejected_not_silently_zipped(self):
        with self.assertRaises(ValueError):
            dominates((1, 2), (1, 2, 0))


if __name__ == "__main__":
    unittest.main(verbosity=2)
