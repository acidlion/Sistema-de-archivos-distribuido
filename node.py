"""
node.py
Lanzador unificado de Nodo Simétrico para el Sistema de Archivos Distribuido.

Cada equipo conectado ejecuta simultáneamente:
  1. Un CoordinatorServer con replicación de metadatos y elección Bully.
  2. Un DataNodeAgent administrando su carpeta local `espacioCompartido`.

Si el líder actual cae (o si caen tanto el líder inicial como el segundo),
cualquier equipo sobreviviente —incluso el último conectado— asume el rol de
Coordinador líder automáticamente.

Uso típico en red local (3 equipos):
  PC 1 (inicia clúster):
    python -m node --node-id nodo_1 --capacity 70 --advertise-host 192.168.1.10
  PC 2 (se une):
    python -m node --node-id nodo_2 --capacity 60 --advertise-host 192.168.1.11 --seed 192.168.1.10:5000
  PC 3 (se une):
    python -m node --node-id nodo_3 --capacity 80 --advertise-host 192.168.1.12 --seed 192.168.1.10:5000
"""
from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
from typing import Any, Optional, Tuple

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from common.config_loader import (
    MAX_CAPACITY_MB,
    MIN_CAPACITY_MB,
    Config,
    ConfigError,
    load_config,
    parse_addr,
)
from coordinator.metadata.block_table import BlockTable
from coordinator.metadata.inodes import InodeManager
from coordinator.metadata.wal import WriteAheadLog
from coordinator.monitor import NodeMonitor
from coordinator.server import CoordinatorServer
from datanode.agent import DataNodeAgent, detect_advertise_host
from datanode.storage import BlockStorage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
)
logger = logging.getLogger("SymmetricNode")


class SymmetricNode:
    """Combina CoordinatorServer (con elección Bully) + DataNodeAgent en un solo nodo."""

    def __init__(
        self,
        node_id: str,
        config: Config,
        capacity_mb: int,
        storage_dir: str,
        metadata_dir: str,
        host: str = "0.0.0.0",
        advertise_host: Optional[str] = None,
        coord_port: int = 5000,
        data_port: int = 6001,
        seed_addr: Optional[Tuple[str, int]] = None,
        election_interval: float = 1.0,
        monitor_check_interval: float = 1.0,
    ) -> None:
        self.node_id = str(node_id).strip()
        self.config = config
        self.seed_addr = tuple(seed_addr) if seed_addr else None

        if advertise_host and advertise_host != "0.0.0.0":
            self.advertise_host = advertise_host
        elif host and host != "0.0.0.0":
            self.advertise_host = host
        elif self.seed_addr:
            self.advertise_host = detect_advertise_host(
                self.seed_addr[0], int(self.seed_addr[1])
            )
        else:
            self.advertise_host = "127.0.0.1"

        snapshot_interval = int(config["metadata"].get("snapshot_interval", 25))
        self.block_table = BlockTable(config)
        self.inodes = InodeManager(self.block_table, config)
        self.wal = WriteAheadLog(
            storage_dir=metadata_dir, snapshot_interval=snapshot_interval
        )
        self.monitor = NodeMonitor(
            heartbeat_timeout=config.failure_timeout,
            check_interval=monitor_check_interval,
        )

        # Si recibe --seed, arranca como candidato sincronizado; si no, inicia como líder
        is_candidate = self.seed_addr is not None
        self.coordinator = CoordinatorServer(
            config=config,
            block_table=self.block_table,
            inodes=self.inodes,
            wal=self.wal,
            monitor=self.monitor,
            is_standby=is_candidate,
            bind_host=host,
            bind_port=coord_port,
            primary_addr=self.seed_addr if is_candidate else (self.advertise_host, coord_port),
            standby_addr=None,
            node_id=self.node_id,
            advertise_host=self.advertise_host,
            enable_election=True,
            election_interval=election_interval,
        )

        self.storage = BlockStorage(
            base_dir=storage_dir,
            quota_mb=capacity_mb,
            block_size_bytes=config.block_size,
        )
        self._bind_host = host
        self._data_port = int(data_port)
        self.datanode: Optional[DataNodeAgent] = None

    @property
    def coord_addr(self) -> Tuple[str, int]:
        return (self.advertise_host, self.coordinator.port)

    @property
    def data_addr(self) -> Tuple[str, int]:
        port = self.datanode.port if self.datanode else self._data_port
        return (self.advertise_host, port)

    @property
    def is_leader(self) -> bool:
        return not self.coordinator.is_standby

    def start(self) -> None:
        """Arranca el Coordinador candidato/líder y luego el DataNode local."""
        self.coordinator.start(blocking=False)

        coord_target = self.seed_addr or self.coord_addr
        peers = [self.coord_addr]
        if self.seed_addr and self.seed_addr not in peers:
            peers.insert(0, self.seed_addr)

        self.datanode = DataNodeAgent(
            node_id=self.node_id,
            storage=self.storage,
            host=self._bind_host,
            port=self._data_port,
            advertise_host=self.advertise_host,
            coordinator_host=coord_target[0],
            coordinator_port=int(coord_target[1]),
            standby_host=self.coord_addr[0],
            standby_port=int(self.coord_addr[1]),
            peer_addrs=peers,
            heartbeat_interval=self.config.heartbeat_interval,
            request_timeout=self.config.client_timeout,
        )
        self.datanode.start(register_with_coordinator=True)

        role = "LÍDER" if self.is_leader else "CANDIDATO"
        logger.info(
            f"Nodo simétrico '{self.node_id}' iniciado ({role}) | "
            f"Coord={self.coord_addr[0]}:{self.coord_addr[1]} | "
            f"DataNode={self.data_addr[0]}:{self.data_addr[1]}"
        )

    def stop(self) -> None:
        """Detiene limpiamente DataNode y Coordinador."""
        if self.datanode is not None:
            self.datanode.stop()
        self.coordinator.stop()


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="node",
        description="Nodo simétrico del DFS (Coordinador con elección Bully + DataNode)",
    )
    parser.add_argument("--config", "-C", default=None, help="Ruta a config.json")
    parser.add_argument(
        "--node-id",
        required=True,
        help="ID único y ordenable del nodo (ej. nodo_1, nodo_2, nodo_3)",
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="IP de escucha local (default: 0.0.0.0)",
    )
    parser.add_argument(
        "--advertise-host",
        default=None,
        help="IP real de esta PC anunciada en la red LAN",
    )
    parser.add_argument(
        "--coord-port",
        type=int,
        default=None,
        help="Puerto TCP del Coordinador en este nodo (default: config.json)",
    )
    parser.add_argument(
        "--data-port",
        type=int,
        default=None,
        help="Puerto TCP del DataNode en este nodo (default: config.json)",
    )
    parser.add_argument(
        "--capacity",
        type=int,
        default=None,
        help=f"Capacidad de espacioCompartido en MB ({MIN_CAPACITY_MB}-{MAX_CAPACITY_MB})",
    )
    parser.add_argument(
        "--storage-dir",
        default=None,
        help="Carpeta local de bloques (default: espacioCompartido)",
    )
    parser.add_argument(
        "--metadata-dir",
        default=None,
        help="Carpeta local de WAL/Snapshots (default: coordinator_data_<node-id>)",
    )
    parser.add_argument(
        "--seed",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección de cualquier nodo ya conectado para unirse al clúster",
    )
    args = parser.parse_args()

    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        logger.error(f"Error de configuración: {exc}")
        return 2

    capacity_mb = args.capacity if args.capacity is not None else int(cfg.capacity_mb)
    if not (MIN_CAPACITY_MB <= capacity_mb <= MAX_CAPACITY_MB):
        logger.error(
            f"La capacidad ({capacity_mb} MB) debe estar entre "
            f"{MIN_CAPACITY_MB} y {MAX_CAPACITY_MB} MB."
        )
        return 2

    coord_port = args.coord_port or int(cfg.coordinator_addr[1])
    data_port = args.data_port or int(cfg["datanode"].get("port", 6001))
    storage_dir = args.storage_dir or cfg.storage_dir
    meta_base = cfg["metadata"].get("dir", "coordinator_data")
    metadata_dir = args.metadata_dir or f"{meta_base}_{args.node_id}"
    seed_addr = parse_addr(args.seed) if args.seed else None

    node = SymmetricNode(
        node_id=args.node_id,
        config=cfg,
        capacity_mb=capacity_mb,
        storage_dir=storage_dir,
        metadata_dir=metadata_dir,
        host=args.host,
        advertise_host=args.advertise_host,
        coord_port=coord_port,
        data_port=data_port,
        seed_addr=seed_addr,
    )

    stop_event = threading.Event()

    def _on_signal(_sig: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    node.start()
    try:
        while not stop_event.is_set():
            stop_event.wait(0.5)
    finally:
        node.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())