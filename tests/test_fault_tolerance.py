import os
import socket
import tempfile
import unittest

from client.api import DFSError, DFSIntegrityError, DFSNotFound
from tests.mock_cluster import MockCluster
from tests.support import B, make_client, make_file, sha_file


class FaultToleranceTests(unittest.TestCase):
    def setUp(self):
        self.cluster = MockCluster(3)
        self.addCleanup(self.cluster.close)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.client = make_client(self.cluster)
        self.src = make_file(self.tmp.name, "src.bin", 6 * B + 100)
        self.dst = os.path.join(self.tmp.name, "dst.bin")
        self.client.put(self.src, "/f.bin")
        self.pages = self.cluster.coord.files["/f.bin"]["pages"]

    def assertDownloadOk(self):
        self.client.get("/f.bin", self.dst)
        self.assertEqual(sha_file(self.src), sha_file(self.dst))

    def test_download_survives_one_datanode_down(self):
        for victim in range(3):                       # cualquiera de los 3 nodos
            with self.subTest(victim=victim + 1):
                c = MockCluster(3)
                self.addCleanup(c.close)
                client = make_client(c)
                client.put(self.src, "/f.bin")
                c.nodes[victim].stop()
                client.get("/f.bin", self.dst)
                self.assertEqual(sha_file(self.src), sha_file(self.dst))
                self.assertGreater(client.stats["failovers"], 0)

    def test_pte_marked_invalid_is_skipped_without_contacting_the_node(self):
        self.cluster.coord.invalid_nodes = {1}        # V=0 en las PTE del nodo 1
        self.assertDownloadOk()
        self.assertEqual(self.cluster.nodes[0].gets, 0)
        self.assertEqual(self.client.stats["failovers"], 0)

    def test_silent_corruption_is_detected_and_replica_used(self):
        primary_frame = self.pages[0]["frames"][0]
        self.cluster.coord.node_of(primary_frame).corrupt(primary_frame)
        self.assertDownloadOk()
        self.assertEqual(self.client.stats["corrupt_blocks"], 1)
        self.assertEqual(self.client.stats["failovers"], 1)

    def test_all_replicas_corrupt_fails_and_leaves_no_partial_file(self):
        for fr in self.pages[2]["frames"]:
            self.cluster.coord.node_of(fr).corrupt(fr)
        with self.assertRaises(DFSIntegrityError):
            self.client.get("/f.bin", self.dst)
        self.assertFalse(os.path.exists(self.dst))
        self.assertFalse(os.path.exists(self.dst + ".part"))

    def test_two_nodes_down_may_lose_pages_and_raises(self):
        self.cluster.nodes[0].stop()
        self.cluster.nodes[1].stop()
        with self.assertRaises(DFSError):
            self.client.get("/f.bin", self.dst)
        self.assertFalse(os.path.exists(self.dst + ".part"))

    def test_upload_with_a_node_down_is_never_committed(self):
        self.cluster.nodes[2].stop()
        with self.assertRaises(DFSError):
            self.client.put(self.src, "/nuevo.bin")
        with self.assertRaises(DFSNotFound):          # escritura atómica: no es visible
            self.client.get("/nuevo.bin", self.dst)
        self.assertNotIn("/nuevo.bin", self.cluster.coord.files)

    def test_coordinator_unreachable_raises_connection_error(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        dead = s.getsockname()
        s.close()
        from client.api import DFSClient, DFSConnectionError
        from common.config_loader import load_config
        with self.assertRaises(DFSConnectionError):
            DFSClient(load_config(), coordinator=dead, standby=False).ls("/")


if __name__ == "__main__":
    unittest.main()
