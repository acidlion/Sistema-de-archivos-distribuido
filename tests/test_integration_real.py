"""
tests/test_integration_real.py
Pruebas de integración end-to-end contra el clúster REAL (sin mocks):
  - CoordinatorServer (Primario + Standby)
  - 3 DataNodeAgent reales con BlockStorage en disco
  - DFSClient + Shell (CLI)
"""
import copy
import os
import tempfile
import time
import unittest
from pathlib import Path

from client.api import DFSClient, DFSPermissionError
from client.cli import Shell
from common.config_loader import Config, DEFAULTS
from coordinator.metadata.block_table import BlockTable
from coordinator.metadata.inodes import InodeManager
from coordinator.metadata.wal import WriteAheadLog
from coordinator.monitor import NodeMonitor
from coordinator.server import CoordinatorServer
from datanode.agent import DataNodeAgent
from datanode.storage import BlockStorage
from tests.support import B, make_file, sha_file


def _make_fast_config(meta_dir: str) -> Config:
    data = copy.deepcopy(DEFAULTS)
    data["heartbeat_interval"] = 0.5
    data["failure_timeout"] = 1.8
    data["metadata"]["dir"] = meta_dir
    data["metadata"]["snapshot_interval"] = 10
    data["client"]["timeout"] = 5
    data["client"]["retries"] = 1
    return Config(data)


class RealClusterIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

        self.meta_primary = str(self.root / "coord_primary")
        self.meta_standby = str(self.root / "coord_standby")
        self.cfg = _make_fast_config(self.meta_primary)

        # 1. Arrancar Coordinador Standby en puerto efímero
        self.standby_bt = BlockTable(self.cfg)
        self.standby_inodes = InodeManager(self.standby_bt, self.cfg)
        self.standby_wal = WriteAheadLog(self.meta_standby, snapshot_interval=10)
        self.standby_mon = NodeMonitor(heartbeat_timeout=1.8, check_interval=0.25)
        self.standby = CoordinatorServer(
            config=self.cfg,
            block_table=self.standby_bt,
            inodes=self.standby_inodes,
            wal=self.standby_wal,
            monitor=self.standby_mon,
            is_standby=True,
            bind_host="127.0.0.1",
            bind_port=0,
        )
        self.standby.start(blocking=False)
        self.addCleanup(self.standby.stop)

        # 2. Arrancar Coordinador Primario apuntando al Standby
        self.primary_bt = BlockTable(self.cfg)
        self.primary_inodes = InodeManager(self.primary_bt, self.cfg)
        self.primary_wal = WriteAheadLog(self.meta_primary, snapshot_interval=10)
        self.primary_mon = NodeMonitor(heartbeat_timeout=1.8, check_interval=0.25)
        self.primary = CoordinatorServer(
            config=self.cfg,
            block_table=self.primary_bt,
            inodes=self.primary_inodes,
            wal=self.primary_wal,
            monitor=self.primary_mon,
            is_standby=False,
            bind_host="127.0.0.1",
            bind_port=0,
            standby_addr=("127.0.0.1", self.standby.port),
        )
        self.primary.start(blocking=False)
        self.addCleanup(self.primary.stop)

        # Enlazar dirección del primario en el Standby para verificación PING en auto-promoción
        self.standby.primary_addr = ("127.0.0.1", self.primary.port)

        # 3. Arrancar 3 DataNodes reales (50 MB cada uno = 150 marcos globales)
        self.agents: list[DataNodeAgent] = []
        self.storages: dict[str, BlockStorage] = {}
        for idx in range(1, 4):
            nid = f"nodo_{idx}"
            st = BlockStorage(
                base_dir=self.root / nid / "espacioCompartido",
                quota_mb=50,
                block_size_bytes=B,
            )
            ag = DataNodeAgent(
                node_id=nid,
                storage=st,
                host="127.0.0.1",
                port=0,
                advertise_host="127.0.0.1",
                coordinator_host="127.0.0.1",
                coordinator_port=self.primary.port,
                standby_host="127.0.0.1",
                standby_port=self.standby.port,
                heartbeat_interval=0.4,
                request_timeout=5.0,
            )
            ag.start(register_with_coordinator=True)
            self.addCleanup(ag.stop)
            self.agents.append(ag)
            self.storages[nid] = st

        self.client = DFSClient(
            self.cfg,
            coordinator=("127.0.0.1", self.primary.port),
            standby=("127.0.0.1", self.standby.port),
        )
        self.shell = Shell(self.client, show_progress=False)

    def _wait_until(self, predicate, timeout: float = 6.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if predicate():
                return True
            time.sleep(0.15)
        return False

    def test_end_to_end_crud_permissions_stat_and_gui_data(self):
        # Verificar 3 nodos activos y 150 marcos totales
        nodes_resp = self.client.nodes()
        nodes = nodes_resp["data"]["nodes"]
        self.assertEqual(len(nodes), 3)
        self.assertTrue(all(n["state"] == "ACTIVO" for n in nodes))

        blocks_resp = self.client.blocks()
        self.assertEqual(len(blocks_resp["data"]["frames"]), 150)

        # Crear carpeta, subir archivo vacío (0 B) y archivo multi-bloque (2.3 MB)
        self.client.mkdir("/docs")
        empty_src = make_file(str(self.root), "vacio.bin", 0)
        self.client.put(empty_src, "/docs/vacio.bin")
        empty_dst = str(self.root / "vacio_out.bin")
        self.client.get("/docs/vacio.bin", empty_dst)
        self.assertEqual(os.path.getsize(empty_dst), 0)

        src = make_file(str(self.root), "tesis.bin", 2 * B + 300_000)
        info = self.client.put(src, "/docs/tesis.bin")
        self.assertEqual(info["blocks"], 3)
        self.assertEqual(info["replicas"], 2)

        # Inspección `stat` con traducción BIN/DEC/HEX
        stat_res = self.shell.execute("stat /docs/tesis.bin 0x1000")
        self.assertTrue(stat_res.ok, stat_res.text)
        self.assertIn("Tabla de Páginas", stat_res.text)
        self.assertIn("Dir. Virtual", stat_res.text)
        self.assertIn("HEX=0x1000", stat_res.text)

        # Permisos globales (chmod r-- bloquea sobrescritura y rm, permite get)
        self.client.chmod("r--", "/docs/tesis.bin")
        with self.assertRaises(DFSPermissionError):
            self.client.put(src, "/docs/tesis.bin")
        with self.assertRaises(DFSPermissionError):
            self.client.rm("/docs/tesis.bin")

        dst = str(self.root / "tesis_out.bin")
        self.client.get("/docs/tesis.bin", dst)
        self.assertEqual(sha_file(src), sha_file(dst))

        # Restaurar escritura y borrar
        self.client.chmod("rw-", "/docs/tesis.bin")
        self.client.rm("/docs/tesis.bin")
        ls_entries = self.client.ls("/docs", long=True)["data"]["entries"]
        self.assertEqual([e["name"] for e in ls_entries], ["vacio.bin"])

    def test_silent_corruption_and_node_crash_with_auto_rereplication(self):
        src = make_file(str(self.root), "video.bin", 3 * B + 4096)
        self.client.put(src, "/video.bin")

        # 1. Corrupción silenciosa en el bloque primario de la página 0
        plan = self.client.get_file_plan("/video.bin")
        p0_primary = plan["pages"][0]["locations"][0]
        corrupt_path = (
            self.storages[p0_primary["node_id"]].base_dir
            / f"blk_{p0_primary['frame']:05d}.bin"
        )
        raw = bytearray(corrupt_path.read_bytes())
        raw[0] ^= 0xFF
        corrupt_path.write_bytes(bytes(raw))

        dst1 = str(self.root / "video_corrupt_test.bin")
        self.client.get("/video.bin", dst1)
        self.assertEqual(sha_file(src), sha_file(dst1))
        self.assertFalse(
            self.storages[p0_primary["node_id"]].verify_block(p0_primary["frame"])
        )
        self.assertGreaterEqual(self.client.stats["failovers"], 1)

        # 2. Caída real de nodo_1 -> detección por heartbeat + V=0 + re-replicación a nodo_2/nodo_3
        self.agents[0].stop()

        node_down = self._wait_until(
            lambda: any(
                n["node_id"] == "nodo_1" and n["state"] == "CAIDO"
                for n in self.client.nodes()["data"]["nodes"]
            ),
            timeout=5.0,
        )
        self.assertTrue(node_down, "El Coordinador no detectó la caída de nodo_1")

        # Esperar a que la auto-reparación restaure 2 réplicas válidas en los nodos sobrevivientes
        repaired = self._wait_until(
            lambda: all(
                sum(1 for loc in p["locations"] if loc["valid"]) == 2
                for p in self.client.get_file_plan("/video.bin")["pages"]
            ),
            timeout=6.0,
        )
        self.assertTrue(repaired, "La re-replicación automática no restauró 2 réplicas válidas")

        dst2 = str(self.root / "video_after_crash.bin")
        self.client.get("/video.bin", dst2)
        self.assertEqual(sha_file(src), sha_file(dst2))

    def test_coordinator_wal_recovery_and_standby_autopromotion(self):
        self.client.mkdir("/persistente")
        src = make_file(str(self.root), "datos.bin", B + 500)
        self.client.put(src, "/persistente/datos.bin")
        self.client.chmod("r--", "/persistente/datos.bin")

        # Esperar a que la cola FIFO termine de replicar el WAL al Standby
        self.primary._standby_queue.join()

        # 1. Caída del Primario -> Standby debe auto-promoverse y servir el archivo
        self.primary.stop()
        dst_standby = str(self.root / "from_standby.bin")
        self.client.get("/persistente/datos.bin", dst_standby)
        self.assertEqual(sha_file(src), sha_file(dst_standby))
        self.assertFalse(self.standby.is_standby)

        # 2. Verificar recuperación desde disco (WAL/Snapshot) en una instancia nueva del primario
        recovered_bt = BlockTable(self.cfg)
        recovered_inodes = InodeManager(recovered_bt, self.cfg)
        recovered_wal = WriteAheadLog(self.meta_primary, snapshot_interval=10)
        recovered_srv = CoordinatorServer(
            config=self.cfg,
            block_table=recovered_bt,
            inodes=recovered_inodes,
            wal=recovered_wal,
            monitor=None,
            is_standby=False,
            bind_host="127.0.0.1",
            bind_port=0,
        )
        recovered_srv._recover_state()

        inode = recovered_inodes.get_inode("/persistente/datos.bin")
        self.assertIsNotNone(inode)
        self.assertEqual(inode["size_bytes"], B + 500)
        self.assertEqual(inode["permissions"], "r--")
        self.assertEqual(len(inode["page_table"]), 2)


if __name__ == "__main__":
    unittest.main()