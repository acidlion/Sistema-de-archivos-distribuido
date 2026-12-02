"""
tests/test_leader_election.py
Pruebas reales de nodos simétricos con elección dinámica de líder (Algoritmo Bully),
descubrimiento dinámico de pares en cliente, resincronización de nodos tardíos y
operación en modo degradado cuando queda 1 solo equipo vivo.
"""
import copy
import tempfile
import time
import unittest
from pathlib import Path

from client.api import DFSClient
from common.config_loader import Config, DEFAULTS
from node import SymmetricNode
from tests.support import B, make_file, sha_file


def _fast_cfg() -> Config:
    data = copy.deepcopy(DEFAULTS)
    data["heartbeat_interval"] = 0.4
    data["failure_timeout"] = 1.6
    data["metadata"]["snapshot_interval"] = 15
    data["client"]["timeout"] = 4
    data["client"]["retries"] = 2
    return Config(data)


class LeaderElectionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.cfg = _fast_cfg()

    def _make_node(self, node_id: str, seed_addr=None) -> SymmetricNode:
        node = SymmetricNode(
            node_id=node_id,
            config=self.cfg,
            capacity_mb=50,
            storage_dir=str(self.root / node_id / "espacioCompartido"),
            metadata_dir=str(self.root / node_id / "meta"),
            host="127.0.0.1",
            advertise_host="127.0.0.1",
            coord_port=0,
            data_port=0,
            seed_addr=seed_addr,
            election_interval=0.35,
            monitor_check_interval=0.25,
        )
        node.start()
        self.addCleanup(node.stop)
        return node

    @staticmethod
    def _wait_until(predicate, timeout: float = 8.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.15)
        return False

    def test_three_nodes_two_die_last_survivor_becomes_leader_and_serves_data(self):
        # 1. Arrancar 3 nodos simétricos: nodo_1 líder inicial, nodo_2 y nodo_3 candidatos
        n1 = self._make_node("nodo_1")
        n2 = self._make_node("nodo_2", seed_addr=n1.coord_addr)
        n3 = self._make_node("nodo_3", seed_addr=n1.coord_addr)

        # Cliente configurado SOLO con nodo_1 (sin conocer nodo_2 ni nodo_3 de antemano)
        client = DFSClient(self.cfg, coordinator=n1.coord_addr, standby=False)

        self.assertTrue(
            self._wait_until(lambda: len(client.nodes()["data"]["nodes"]) == 3),
            "Los 3 nodos no quedaron registrados a tiempo",
        )

        # Subir archivo multi-bloque (2.2 MB = 3 bloques x 2 réplicas)
        src = make_file(str(self.root), "proyecto.bin", 2 * B + 200_000)
        info = client.put(src, "/proyecto.bin")
        self.assertEqual(info["replicas"], 2)

        # Garantizar que el WAL de nodo_1 llegó a nodo_2 y nodo_3
        n1.coordinator._standby_queue.join()

        # 2. Cae nodo_1 (líder original) -> nodo_2 gana elección Bully y re-replica
        n1.stop()

        self.assertTrue(
            self._wait_until(lambda: n2.is_leader, timeout=6.0),
            "nodo_2 no asumió como líder tras la caída de nodo_1",
        )
        self.assertFalse(n3.is_leader)

        # Esperar detección de caída de nodo_1 y auto-reparación (2 réplicas en n2 y n3)
        self.assertTrue(
            self._wait_until(
                lambda: all(
                    sum(1 for loc in p["locations"] if loc["valid"]) == 2
                    for p in client.get_file_plan("/proyecto.bin")["pages"]
                ),
                timeout=8.0,
            ),
            "La auto-reparación no completó las 2 réplicas entre nodo_2 y nodo_3",
        )

        # Garantizar que el WAL de re-replicación en nodo_2 llegó a nodo_3
        n2.coordinator._standby_queue.join()

        dst_after_n1 = str(self.root / "after_n1.bin")
        client.get("/proyecto.bin", dst_after_n1)
        self.assertEqual(sha_file(src), sha_file(dst_after_n1))

        # 3. Cae nodo_2 (segundo líder) -> SOLO queda nodo_3 vivo
        n2.stop()

        self.assertTrue(
            self._wait_until(lambda: n3.is_leader, timeout=6.0),
            "nodo_3 (último sobreviviente) no asumió el rol de líder",
        )

        # El mismo cliente descubre a nodo_3 automáticamente y descarga el archivo íntegro
        dst_after_n2 = str(self.root / "after_n2.bin")
        client.get("/proyecto.bin", dst_after_n2)
        self.assertEqual(sha_file(src), sha_file(dst_after_n2))

        # Además, nodo_3 solo puede seguir aceptando escrituras en modo degradado (1 copia)
        degraded_src = make_file(str(self.root), "emergencia.bin", B + 1234)
        deg_info = client.put(degraded_src, "/emergencia.bin")
        self.assertEqual(deg_info["replicas"], 1)

        degraded_dst = str(self.root / "emergencia_out.bin")
        client.get("/emergencia.bin", degraded_dst)
        self.assertEqual(sha_file(degraded_src), sha_file(degraded_dst))

    def test_late_joining_node_syncs_snapshot_and_heals_degraded_file(self):
        # Arranca solo 1 nodo y guarda un archivo en modo degradado (1 copia)
        n1 = self._make_node("nodo_1")
        client = DFSClient(self.cfg, coordinator=n1.coord_addr, standby=False)

        src = make_file(str(self.root), "solo.bin", B + 5000)
        info = client.put(src, "/solo.bin")
        self.assertEqual(info["replicas"], 1)

        # Se une nodo_2 TARDE vía --seed: debe recibir snapshot y disparar auto-curación
        n2 = self._make_node("nodo_2", seed_addr=n1.coord_addr)

        self.assertIsNotNone(
            n2.inodes.get_inode("/solo.bin"),
            "nodo_2 no recibió el snapshot completo al unirse tarde",
        )

        # Esperar auto-curación (ahora /solo.bin debe tener 2 réplicas válidas)
        self.assertTrue(
            self._wait_until(
                lambda: all(
                    sum(1 for loc in p["locations"] if loc["valid"]) == 2
                    for p in client.get_file_plan("/solo.bin")["pages"]
                ),
                timeout=8.0,
            ),
            "La auto-curación no replicó /solo.bin hacia nodo_2",
        )
        n1.coordinator._standby_queue.join()

        # Cae nodo_1 -> nodo_2 asume como líder y sirve /solo.bin intacto
        n1.stop()
        self.assertTrue(self._wait_until(lambda: n2.is_leader, timeout=6.0))

        dst = str(self.root / "solo_from_n2.bin")
        client.get("/solo.bin", dst)
        self.assertEqual(sha_file(src), sha_file(dst))


if __name__ == "__main__":
    unittest.main()