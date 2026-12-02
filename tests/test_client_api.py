import os
import tempfile
import unittest

from client.api import (DFSError, DFSNotFound, DFSPermissionError, normalize_path)
from client.cli import Shell
from tests.mock_cluster import MockCluster
from tests.support import B, make_client, make_file, sha_file


class ClientBase(unittest.TestCase):
    def setUp(self):
        self.cluster = MockCluster(3)
        self.addCleanup(self.cluster.close)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.client = make_client(self.cluster)

    def tmpfile(self, name, size):
        return make_file(self.tmp.name, name, size)

    def path(self, name):
        return os.path.join(self.tmp.name, name)


class PutGetTests(ClientBase):
    def test_roundtrip_various_sizes(self):
        for size in (0, 1, B - 1, B, B + 1, 3 * B + 12345):
            with self.subTest(size=size):
                src = self.tmpfile("src.bin", size)
                info = self.client.put(src, "/f.bin")
                self.assertEqual(info["blocks"], -(-size // B))
                dst = self.path("dst.bin")
                self.client.get("/f.bin", dst)
                self.assertEqual(os.path.getsize(dst), size)
                self.assertEqual(sha_file(src), sha_file(dst))
                os.remove(dst)

    def test_every_block_is_stored_on_two_distinct_nodes(self):
        self.client.put(self.tmpfile("a.bin", 5 * B), "/a.bin")
        for blk in self.cluster.coord.files["/a.bin"]["pages"]:
            owners = {fr // 100 for fr in blk["frames"]}
            self.assertEqual(len(blk["frames"]), 2)
            self.assertEqual(len(owners), 2)
        self.assertEqual(sum(len(n.store) for n in self.cluster.nodes), 10)

    def test_progress_callback_reaches_total(self):
        calls = []
        self.client.put(self.tmpfile("a.bin", 4 * B), "/a.bin", lambda d, t: calls.append((d, t)))
        self.assertEqual(len(calls), 4)
        self.assertEqual(calls[-1], (4, 4))

    def test_put_into_directory_path_uses_local_name(self):
        self.client.mkdir("/docs")
        self.client.put(self.tmpfile("tesis.pdf", 10), "/docs/")
        self.assertIn("/docs/tesis.pdf", self.cluster.coord.files)

    def test_get_into_existing_directory(self):
        self.client.put(self.tmpfile("a.bin", 100), "/a.bin")
        self.client.get("/a.bin", self.tmp.name)
        self.assertTrue(os.path.isfile(self.path("a.bin")))

    def test_errors(self):
        with self.assertRaises(DFSNotFound):
            self.client.put(self.path("no_existe.bin"), "/x")
        with self.assertRaises(DFSNotFound):
            self.client.get("/no_existe", self.path("out"))
        self.assertFalse(os.path.exists(self.path("out")))
        self.assertFalse(os.path.exists(self.path("out.part")))

    def test_permissions(self):
        self.client.put(self.tmpfile("a.bin", 100), "/a.bin")
        self.client.chmod("-w-", "/a.bin")
        with self.assertRaises(DFSPermissionError):
            self.client.get("/a.bin", self.path("out"))
        self.client.chmod("r--", "/a.bin")                  # E=0: protegido contra escritura
        with self.assertRaises(DFSPermissionError):
            self.client.put(self.tmpfile("b.bin", 100), "/a.bin")
        self.client.get("/a.bin", self.path("out"))         # lectura sí permitida
        self.assertTrue(os.path.isfile(self.path("out")))

    def test_normalize_path(self):
        cases = {"": "/", "/": "/", "a/b": "/a/b", "/a//b/../c/": "/a/c", "\\x\\y": "/x/y", "/..": "/"}
        for raw, expected in cases.items():
            self.assertEqual(normalize_path(raw), expected, raw)

    def test_standby_takes_over_when_coordinator_is_down(self):
        import socket
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        dead = s.getsockname()
        s.close()
        from client.api import DFSClient
        from common.config_loader import load_config
        c = DFSClient(load_config(), coordinator=dead, standby=self.cluster.addr)
        c.mkdir("/desde_standby")
        self.assertIn("/desde_standby", self.cluster.coord.dirs)


class ShellTests(ClientBase):
    def setUp(self):
        super().setUp()
        self.sh = Shell(self.client, show_progress=False)

    def test_full_session(self):
        src = self.tmpfile("src.bin", 2 * B + 5)
        dst = self.path("dst.bin")
        self.assertTrue(self.sh.dispatch(["mkdir", "/docs"]).ok)
        res = self.sh.dispatch(["put", src, "/docs/src.bin"])
        self.assertTrue(res.ok, res.text)
        self.assertIn("3 bloque", res.text)
        ls = self.sh.execute("ls -l /docs")
        self.assertTrue(ls.ok)
        self.assertIn("src.bin", ls.text)
        self.assertIn(str(2 * B + 5), ls.text)
        self.assertIn("-rw-", ls.text)
        self.assertIn("docs/", self.sh.execute("ls /").text)
        self.assertTrue(self.sh.dispatch(["chmod", "r--", "/docs/src.bin"]).ok)
        self.assertTrue(self.sh.dispatch(["get", "/docs/src.bin", dst]).ok)
        self.assertEqual(sha_file(src), sha_file(dst))
        self.assertTrue(self.sh.dispatch(["rm", "/docs/src.bin"]).ok)
        self.assertNotIn("src.bin", self.sh.execute("ls /docs").text)

    def test_monitoring_commands(self):
        self.sh.dispatch(["put", self.tmpfile("a.bin", 2 * B), "/a.bin"])
        nodes = self.sh.dispatch(["nodes"]).text
        self.assertIn("ACTIVO", nodes)
        self.assertIn("Total:", nodes)
        blocks = self.sh.dispatch(["blocks"]).text
        self.assertIn("primarios 2", blocks)
        self.assertIn("réplicas 2", blocks)
        self.cluster.nodes[1].stop()
        self.assertIn("CAIDO", self.sh.dispatch(["df"]).text)
        self.assertIn("en nodos caídos", self.sh.dispatch(["blocks"]).text)
        self.assertIn("stat /a.bin", self.sh.execute("stat /a.bin 0x10").text)

    def test_usage_errors(self):
        for line in ("chmod xyz /a", "chmod r--", "mkdir", "rm", "put", "get", "stat",
                     "stat /a abc", "stat /a -5", "ls -z", "ls /a /b"):
            with self.subTest(line=line):
                res = self.sh.execute(line)
                self.assertFalse(res.ok)
                self.assertTrue(res.text.startswith("uso:"), res.text)

    def test_unknown_and_error_paths(self):
        self.assertIn("comando no encontrado", self.sh.execute("foo").text)
        self.assertFalse(self.sh.execute("foo").ok)
        self.assertFalse(self.sh.execute('ls "sin cerrar').ok)
        res = self.sh.execute("rm /no_existe")
        self.assertFalse(res.ok)
        self.assertTrue(res.text.startswith("rm:"))
        self.assertEqual(self.sh.execute("").text, "")


if __name__ == "__main__":
    unittest.main()
