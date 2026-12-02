"""Pruebas de concurrencia del cliente: varios clientes en paralelo, archivos > 15 MB.

Por defecto usa el clúster simulado. Con DFS_REAL=1 apunta al Coordinador real
definido en config.json (o DFS_COORDINATOR=host:puerto) para la prueba de estrés
final de la Fase 5.
"""
import os
import tempfile
import threading
import unittest

from client.api import DFSClient
from common.config_loader import load_config
from tests.mock_cluster import MockCluster
from tests.support import B, make_client, make_file, sha_file

N_CLIENTS = 4
FILE_SIZE = 15 * B + 777          # > 15 MB, con bloque final parcial


class ConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.real = bool(os.environ.get("DFS_REAL"))
        if not self.real:
            self.cluster = MockCluster(3)
            self.addCleanup(self.cluster.close)

    def new_client(self):
        return DFSClient(load_config()) if self.real else make_client(self.cluster)

    def test_parallel_clients_put_and_get_large_files(self):
        errors, remotes = [], []

        def worker(i):
            try:
                client = self.new_client()
                src = make_file(self.tmp.name, f"src{i}.bin", FILE_SIZE)
                remote = f"/stress_{os.getpid()}_{i}.bin"
                remotes.append(remote)
                client.put(src, remote)
                dst = os.path.join(self.tmp.name, f"dst{i}.bin")
                client.get(remote, dst)
                if sha_file(src) != sha_file(dst):
                    errors.append(f"cliente {i}: contenido distinto")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"cliente {i}: {exc!r}")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(N_CLIENTS)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=180)
        self.assertEqual(errors, [])
        if self.real:
            c = self.new_client()
            for r in remotes:
                c.rm(r)

    def test_many_concurrent_readers_of_the_same_file(self):
        if self.real:
            self.skipTest("solo con clúster simulado")
        src = make_file(self.tmp.name, "shared.bin", 8 * B + 1)
        make_client(self.cluster).put(src, "/shared.bin")
        expected, errors = sha_file(src), []

        def reader(i):
            try:
                dst = os.path.join(self.tmp.name, f"r{i}.bin")
                make_client(self.cluster).get("/shared.bin", dst)
                if sha_file(dst) != expected:
                    errors.append(f"lector {i}: contenido distinto")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"lector {i}: {exc!r}")

        threads = [threading.Thread(target=reader, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=120)
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
