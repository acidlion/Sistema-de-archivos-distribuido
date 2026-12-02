"""
Servidor TCP multihilo del Coordinador (NameNode) con soporte para:
  - Clúster simétrico de N nodos candidatos con elección dinámica de líder (Bully).
  - Resincronización completa para nodos tardíos/reincorporados (REGISTER_PEER / REQUEST_SYNC).
  - Replicación FIFO de WAL y Snapshots a todos los pares candidatos (fan-out SYNC_META).
  - Descubrimiento dinámico de pares (`peers`) y redirección automática (`REDIRECT`).
  - Escrituras en modo degradado cuando queda 1 solo equipo + auto-curación al reconectar.
  - Tolerancia a fallos de DataNodes (V=0 en PTEs + REPLICATE_BLOCK automático).
"""
from __future__ import annotations

import argparse
import logging
import math
import os
import posixpath
import queue
import signal
import socket
import sys
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional, Tuple

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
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
from common.protocol import (
    Actions,
    ProtocolError,
    make_error_response,
    make_ok_response,
    recv_message,
    send_message,
    send_request,
)
from coordinator.locks import LockManager
from coordinator.metadata.block_table import BlockTable, NoSpaceError
from coordinator.metadata.inodes import InodeManager
from coordinator.metadata.wal import WriteAheadLog
from coordinator.monitor import NodeMonitor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [Coordinator] %(message)s",
)
logger = logging.getLogger("CoordinatorServer")


@dataclass
class PendingAllocation:
    """Reserva temporal de bloques entre ALLOCATE_WRITE y COMMIT_WRITE."""
    txn_id: str
    path: str
    size_bytes: int
    permissions: str
    allocations: list[list[dict[str, Any]]]
    created_at: float = field(default_factory=time.time)
    expires_at: float = 0.0

    def all_frame_ids(self) -> list[int]:
        frames: list[int] = []
        for page_replicas in self.allocations:
            for item in page_replicas:
                frames.append(int(item.get("frame", item.get("frame_id"))))
        return frames


def _normalize_dfs_path(path: str) -> str:
    clean = "/" + str(path or "").replace("\\", "/").strip("/")
    return posixpath.normpath(clean)


def _detect_local_ip(target_host: str, target_port: int) -> str:
    if target_host in ("127.0.0.1", "localhost", "::1"):
        return "127.0.0.1"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect((target_host, int(target_port)))
            ip = probe.getsockname()[0]
            if ip and ip != "0.0.0.0":
                return ip
    except OSError:
        pass
    return "127.0.0.1"


class CoordinatorServer:
    """Servidor TCP multihilo que coordina el sistema de archivos distribuido."""

    def __init__(
        self,
        config: Config,
        block_table: BlockTable,
        inodes: InodeManager,
        wal: Optional[WriteAheadLog],
        monitor: Optional[NodeMonitor],
        is_standby: bool = False,
        bind_host: Optional[str] = None,
        bind_port: Optional[int] = None,
        primary_addr: Optional[Tuple[str, int]] = None,
        standby_addr: Optional[Tuple[str, int]] = None,
        node_id: Optional[str] = None,
        advertise_host: Optional[str] = None,
        enable_election: bool = False,
        election_interval: float = 1.0,
    ) -> None:
        self.config = config
        self.block_table = block_table
        self.inodes = inodes
        self.wal = wal
        self.monitor = monitor
        self.is_standby = is_standby
        self.enable_election = enable_election
        self.election_interval = float(election_interval)

        self.node_id: str = (
            str(node_id).strip()
            if node_id
            else ("coord_standby" if is_standby else "coord_primary")
        )

        self.primary_addr: Optional[Tuple[str, int]] = (
            tuple(primary_addr) if primary_addr else config.coordinator_addr
        )
        self.standby_addr: Optional[Tuple[str, int]] = (
            tuple(standby_addr) if standby_addr else (None if enable_election else config.standby_addr)
        )

        if bind_host is not None:
            self.host = bind_host
        else:
            self.host = (
                self.standby_addr[0]
                if (is_standby and self.standby_addr)
                else (self.primary_addr[0] if self.primary_addr else "0.0.0.0")
            )

        if bind_port is not None:
            self.port = int(bind_port)
        else:
            self.port = int(
                self.standby_addr[1]
                if (is_standby and self.standby_addr)
                else (self.primary_addr[1] if self.primary_addr else 5000)
            )

        if advertise_host and advertise_host != "0.0.0.0":
            self.advertise_host = advertise_host
        elif self.host and self.host != "0.0.0.0":
            self.advertise_host = self.host
        elif self.primary_addr:
            self.advertise_host = _detect_local_ip(self.primary_addr[0], self.primary_addr[1])
        else:
            self.advertise_host = "127.0.0.1"

        self.block_size: int = int(config.block_size)
        self.replication_factor: int = int(config.replication_factor)
        self.allocation_ttl: float = float(config.get("allocation_ttl_sec", 60))
        self.allow_degraded_writes: bool = bool(config.get("allow_degraded_writes", True))

        self.locks = LockManager()
        self._pending_tx: dict[str, PendingAllocation] = {}
        self._committed_tx: deque[str] = deque(maxlen=256)
        self._tx_lock = threading.Lock()
        self._election_lock = threading.Lock()
        self._peers_lock = threading.Lock()
        self._re_rep_lock = threading.Lock()

        # Registro de pares coordinadores candidatos: peer_id -> (host, port)
        self.peers: dict[str, Tuple[str, int]] = {}
        self._leader_id: Optional[str] = None if is_standby else self.node_id
        self._coordinator_announced = threading.Event()

        self._server_sock: Optional[socket.socket] = None
        self._running = threading.Event()
        self._gc_thread: Optional[threading.Thread] = None
        self._standby_queue: queue.Queue[Optional[dict[str, Any]]] = queue.Queue()
        self._standby_thread: Optional[threading.Thread] = None
        self._watch_thread: Optional[threading.Thread] = None

        if self.monitor is not None:
            self.monitor.on_node_down = self._on_node_down
            self.monitor.on_node_up = self._on_node_up

    @property
    def self_addr(self) -> Tuple[str, int]:
        return (self.advertise_host, self.port)

    # GESTIÓN DE PARES Y RESPUESTAS ENRIQUECIDAS CON `peers`
    def _merge_peers_map(self, peers_map: Optional[dict[str, Any]]) -> None:
        if not isinstance(peers_map, dict):
            return
        with self._peers_lock:
            for pid, raw_addr in peers_map.items():
                if isinstance(raw_addr, (list, tuple)) and len(raw_addr) == 2:
                    host, port = str(raw_addr[0]), int(raw_addr[1])
                    if host and host != "0.0.0.0" and port > 0:
                        self.peers[str(pid)] = (host, port)

    def _get_peers_map(self) -> dict[str, list[Any]]:
        with self._peers_lock:
            return {pid: [addr[0], addr[1]] for pid, addr in self.peers.items()}

    def _get_peer_addrs_list(self) -> list[list[Any]]:
        """Devuelve lista ordenada [[host, port], ...] poniendo primero al líder vigente."""
        ordered: list[Tuple[str, int]] = []
        leader = self.self_addr if not self.is_standby else self.primary_addr
        if leader and leader[0] not in ("", "0.0.0.0") and leader[1] > 0:
            ordered.append((leader[0], int(leader[1])))

        with self._peers_lock:
            for pid in sorted(self.peers.keys()):
                addr = self.peers[pid]
                if addr not in ordered:
                    ordered.append(addr)

        if self.standby_addr and self.standby_addr not in ordered:
            if self.standby_addr[0] not in ("", "0.0.0.0") and self.standby_addr[1] > 0:
                ordered.append(self.standby_addr)

        return [[h, p] for h, p in ordered]

    def _get_replication_targets(self) -> list[Tuple[str, int]]:
        """Retorna todos los coordinadores candidatos distintos de esta instancia."""
        targets: list[Tuple[str, int]] = []
        my_addrs = {self.self_addr, (self.host, self.port)}

        with self._peers_lock:
            for pid, addr in self.peers.items():
                if pid == self.node_id or addr in my_addrs:
                    continue
                if addr not in targets:
                    targets.append(addr)

        if (
            self.standby_addr
            and self.standby_addr not in my_addrs
            and self.standby_addr not in targets
        ):
            targets.append(self.standby_addr)

        return targets

    def _with_peers(self, resp: dict[str, Any]) -> dict[str, Any]:
        """Adjunta la lista de pares conocidos a las respuestas OK para descubrimiento dinámico."""
        if str(resp.get("status", "")).upper() == "OK":
            resp["peers"] = self._get_peer_addrs_list()
        return resp

    # CICLO DE VIDA, UNIÓN AL CLÚSTER Y RECUPERACIÓN WAL/SNAPSHOT
    def start(self, blocking: bool = True) -> None:
        """Recupera metadatos, abre el socket TCP, se une al clúster e inicia servicios."""
        self._recover_state()

        self._running.set()
        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(64)
        self._server_sock.settimeout(0.5)
        self.port = int(self._server_sock.getsockname()[1])

        with self._peers_lock:
            self.peers[self.node_id] = self.self_addr

        if not self.is_standby:
            self.primary_addr = self.self_addr
            self._leader_id = self.node_id
            self._start_active_services()
        else:
            # Si arranca como candidato/standby y ya existe un líder vivo, sincroniza snapshot
            if self.primary_addr and self.primary_addr != self.self_addr:
                self._join_cluster_via_seed(self.primary_addr)
            if self.enable_election:
                self._start_leader_watcher()

        role_label = "CANDIDATO/STANDBY" if self.is_standby else "LÍDER/PRIMARIO"
        logger.info(
            f"Coordinador '{self.node_id}' ({role_label}) escuchando en "
            f"{self.host}:{self.port} (anunciado como {self.advertise_host}:{self.port})"
        )

        if blocking:
            self._accept_loop()
        else:
            threading.Thread(
                target=self._accept_loop,
                name=f"Coordinator-{self.node_id}",
                daemon=True,
            ).start()

    def _start_active_services(self) -> None:
        if self.monitor is not None:
            self.monitor.start()
        if self._gc_thread is None or not self._gc_thread.is_alive():
            self._gc_thread = threading.Thread(
                target=self._gc_loop, name=f"GC-{self.node_id}", daemon=True
            )
            self._gc_thread.start()
        if self._standby_thread is None or not self._standby_thread.is_alive():
            self._standby_thread = threading.Thread(
                target=self._standby_sync_loop,
                name=f"PeerReplicator-{self.node_id}",
                daemon=True,
            )
            self._standby_thread.start()

    def _start_leader_watcher(self) -> None:
        if self._watch_thread is None or not self._watch_thread.is_alive():
            self._watch_thread = threading.Thread(
                target=self._leader_watch_loop,
                name=f"LeaderWatcher-{self.node_id}",
                daemon=True,
            )
            self._watch_thread.start()

    def _join_cluster_via_seed(self, seed_addr: Tuple[str, int]) -> bool:
        """
        Registra este candidato ante el líder (siguiendo REDIRECT si la semilla no es líder)
        y descarga un snapshot completo para quedar 100 % sincronizado al instante.
        """
        target = tuple(seed_addr)
        for _ in range(3):
            try:
                resp, _ = send_request(
                    target[0],
                    int(target[1]),
                    {
                        "action": Actions.REGISTER_PEER,
                        "node_id": self.node_id,
                        "host": self.advertise_host,
                        "port": self.port,
                    },
                    timeout=3.0,
                )
            except Exception:
                return False

            if str(resp.get("status", "")).upper() == "OK":
                self._merge_peers_map(resp.get("peers_map"))
                leader = resp.get("leader")
                if isinstance(leader, (list, tuple)) and len(leader) == 2:
                    self.primary_addr = (str(leader[0]), int(leader[1]))
                self._leader_id = resp.get("leader_id") or self._leader_id

                snapshot = resp.get("snapshot")
                if snapshot is not None:
                    self._install_snapshot(snapshot)
                logger.info(
                    f"Candidato '{self.node_id}' sincronizado con líder "
                    f"{self.primary_addr} (seq={self.wal.seq if self.wal else 0}, "
                    f"pares={len(self.peers)})."
                )
                return True

            if resp.get("error_code") == "REDIRECT" and resp.get("leader"):
                leader = resp["leader"]
                target = (str(leader[0]), int(leader[1]))
                self.primary_addr = target
                continue
            return False
        return False

    def _sync_from_leader(self) -> bool:
        """Descarga un snapshot completo del líder actual (resincronización ante brecha WAL)."""
        if not self.primary_addr or self.primary_addr == self.self_addr:
            return False
        try:
            resp, _ = send_request(
                self.primary_addr[0],
                int(self.primary_addr[1]),
                {
                    "action": Actions.REQUEST_SYNC,
                    "node_id": self.node_id,
                    "host": self.advertise_host,
                    "port": self.port,
                },
                timeout=3.0,
            )
            if str(resp.get("status", "")).upper() == "OK":
                self._merge_peers_map(resp.get("peers_map"))
                if resp.get("snapshot") is not None:
                    self._install_snapshot(resp["snapshot"])
                return True
        except Exception:
            pass
        return False

    def _install_snapshot(self, snapshot: dict[str, Any]) -> None:
        with self.locks.global_lock():
            if self.wal is not None:
                self.wal.apply_replica_sync(snapshot=snapshot)
            self.block_table.load_from_dict(snapshot.get("block_table", {}))
            self.inodes.load_from_dict(snapshot.get("inodes", {}))

    def _build_full_snapshot(self) -> dict[str, Any]:
        return {
            "last_seq": self.wal.seq if self.wal is not None else 0,
            "timestamp": time.time(),
            "block_table": self.block_table.to_dict(),
            "inodes": self.inodes.to_dict(),
        }

    def _accept_loop(self) -> None:
        while self._running.is_set():
            sock = self._server_sock
            if sock is None:
                break
            try:
                client_sock, addr = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self._running.is_set():
                    break
                raise

            threading.Thread(
                target=self._handle_connection,
                args=(client_sock, addr),
                daemon=True,
            ).start()

    def stop(self) -> None:
        """Detiene ordenadamente el servidor, el monitor y los hilos auxiliares."""
        logger.info(f"Deteniendo Coordinador '{self.node_id}'...")
        self._running.clear()
        self._standby_queue.put(None)
        if self._standby_thread is not None and self._standby_thread.is_alive():
            self._standby_thread.join(timeout=1.5)
        if self._watch_thread is not None and self._watch_thread.is_alive():
            self._watch_thread.join(timeout=1.5)
        if self.monitor is not None:
            try:
                self.monitor.stop()
            except Exception as exc:
                logger.warning(f"Error deteniendo monitor: {exc}")

        if self._server_sock is not None:
            try:
                self._server_sock.close()
            except OSError:
                pass
            self._server_sock = None

    def _recover_state(self) -> None:
        """Restaura snapshot y reproduce entradas pendientes del WAL en memoria."""
        if self.wal is None:
            return
        try:
            recovered = self.wal.load_recovery()
            if not recovered:
                return

            with self.locks.global_lock():
                snapshot = recovered.get("snapshot")
                if snapshot:
                    self.block_table.load_from_dict(snapshot.get("block_table", {}))
                    self.inodes.load_from_dict(snapshot.get("inodes", {}))

                entries = recovered.get("entries", [])
                for entry in entries:
                    self._apply_wal_entry(entry)

                if self.monitor is not None:
                    self._seed_monitor_from_block_table()

            logger.info(
                f"Estado recuperado desde persistencia: "
                f"snapshot={'sí' if snapshot else 'no'}, "
                f"{len(entries)} entradas WAL reproducidas, "
                f"{len(self.block_table.nodes)} nodo(s), "
                f"{len(self.inodes.inodes)} i-nodo(s)."
            )
        except Exception as exc:
            logger.exception(f"Error durante recuperación de metadatos: {exc}")

    def _seed_monitor_from_block_table(self) -> None:
        """Carga en NodeMonitor los DataNodes conocidos respetando su estado alive actual."""
        if self.monitor is None:
            return
        for nid, node in self.block_table.nodes.items():
            rec = self.monitor.register_node(
                node_id=nid,
                host=node["host"],
                port=int(node["port"]),
                capacity_mb=float(node["capacity_mb"]),
            )
            if not node.get("alive", True):
                # Preservar nodos que ya estaban caídos antes del reinicio/promoción
                with self.monitor._lock:
                    if nid in self.monitor._nodes:
                        self.monitor._nodes[nid]["status"] = "DOWN"
                        self.monitor._nodes[nid]["state"] = "CAIDO"
                        self.monitor._nodes[nid]["last_heartbeat"] = 0.0
                        self.monitor._down_notified.add(nid)
                _ = rec

    def _apply_wal_entry(self, entry: dict[str, Any]) -> None:
        """Reproduce de forma determinista una entrada WAL sobre block_table e inodes."""
        op = str(entry.get("op", "")).upper()
        p = entry.get("payload") or {}

        try:
            if op == "REGISTER_NODE":
                fr = p.get("frame_range")
                forced = (
                    (int(fr[0]), int(fr[1]))
                    if isinstance(fr, (list, tuple)) and len(fr) == 2
                    else None
                )
                self.block_table.register_node(
                    node_id=p["node_id"],
                    host=p["host"],
                    port=int(p["port"]),
                    capacity_mb=int(p["capacity_mb"]),
                    existing_blocks=p.get("existing_blocks", []),
                    forced_frame_range=forced,
                )
            elif op == "COMMIT_WRITE":
                path = p["path"]
                existing = self.inodes.get_inode(path)
                if existing is not None:
                    old_frames = self.inodes.remove(path)
                    if old_frames:
                        self.block_table.release_frames(old_frames)
                page_table = self.block_table.commit_blocks(
                    allocations=p.get("allocations", []),
                    checksums=p.get("checksums", []),
                    permissions=p.get("permissions", "rw-"),
                    block_sizes=p.get("block_sizes"),
                    path=path,
                )
                inode_data = self.inodes.create_file(
                    path=path,
                    size_bytes=int(p.get("size_bytes", 0)),
                    page_table=page_table,
                    permissions=p.get("permissions", "rw-"),
                )
                frame_ids = [
                    int(rep.get("frame", rep.get("frame_id")))
                    for page_reps in p.get("allocations", [])
                    for rep in page_reps
                ]
                self.block_table.bind_inode(frame_ids, int(inode_data["inode_id"]), path=path)
            elif op == "MKDIR":
                path = p["path"]
                if self.inodes.get_inode(path) is None:
                    self.inodes.mkdir(path, permissions=p.get("permissions", "rwx"))
            elif op == "RM":
                path = p["path"]
                if self.inodes.get_inode(path) is not None:
                    frames = self.inodes.remove(path)
                    if frames:
                        self.block_table.release_frames(frames)
            elif op == "CHMOD":
                path = p["path"]
                if self.inodes.get_inode(path) is not None:
                    self.inodes.chmod(path, p["permissions"])
            elif op == "NODE_DOWN":
                nid = p["node_id"]
                self.block_table.mark_node_down(nid)
                self.inodes.mark_node_frames_validity(nid, valid=False)
            elif op == "NODE_UP":
                nid = p["node_id"]
                self.block_table.mark_node_up(nid)
                self.inodes.mark_node_frames_validity(nid, valid=True)
            elif op == "REPLICATE_COMMIT":
                new_pte = self.block_table.commit_single_replica(
                    frame_id=int(p["new_frame"]),
                    inode_id=int(p["inode_id"]),
                    page_num=int(p["page_num"]),
                    path=p["path"],
                    checksum=p.get("checksum"),
                    size=int(p.get("size", 0)),
                    permissions=p.get("permissions", "rw-"),
                )
                self.inodes.add_replica_pte(
                    inode_id=int(p["inode_id"]),
                    page_num=int(p["page_num"]),
                    new_pte=new_pte,
                    replace_dead_frame=p.get("old_frame"),
                )
        except Exception as exc:
            logger.warning(f"No se pudo reproducir entrada WAL op={op}: {exc}")

    # ELECCIÓN DINÁMICA DE LÍDER (ALGORITMO BULLY)
    def _ping_addr(self, addr: Optional[Tuple[str, int]], timeout: float = 1.0) -> Optional[dict[str, Any]]:
        if not addr or addr == self.self_addr:
            return None
        try:
            resp, _ = send_request(
                addr[0], int(addr[1]), {"action": Actions.PING}, timeout=timeout
            )
            if str(resp.get("status", "")).upper() == "OK":
                return resp
        except Exception:
            pass
        return None

    def _leader_watch_loop(self) -> None:
        """Vigila periódicamente al líder actual; si cae, dispara elección Bully."""
        while self._running.is_set():
            if not self.is_standby:
                time.sleep(self.election_interval)
                continue

            resp = self._ping_addr(self.primary_addr, timeout=1.0)
            if resp is not None:
                self._merge_peers_map(resp.get("peers_map"))
                # Si el líder respondió como STANDBY (raro), seguir su líder real
                if resp.get("role") == "STANDBY" and resp.get("leader"):
                    ldr = resp["leader"]
                    self.primary_addr = (str(ldr[0]), int(ldr[1]))
            else:
                logger.warning(
                    f"Candidato '{self.node_id}' perdió contacto con líder "
                    f"{self.primary_addr}. Iniciando elección Bully..."
                )
                self._run_bully_election()

            time.sleep(self.election_interval)

    def _run_bully_election(self) -> bool:
        """
        Algoritmo Bully orientado a disponibilidad:
          - Prioridad: menor `node_id` alfabéticamente (ej. nodo_1 > nodo_2 > nodo_3).
          - Consulta solo a los pares con mayor prioridad.
          - Si alguno responde ALIVE, espera anuncio COORDINATOR.
          - Si ninguno responde (incluso si somos el único nodo vivo), asume como LÍDER.
        Retorna True si esta instancia quedó como LÍDER.
        """
        with self._election_lock:
            if not self.is_standby:
                return True

            # Verificar una última vez si el líder actual ya volvió
            if self._ping_addr(self.primary_addr, timeout=0.8) is not None:
                return False

            with self._peers_lock:
                higher_peers = [
                    (pid, addr)
                    for pid, addr in sorted(self.peers.items())
                    if pid < self.node_id and addr != self.self_addr
                ]

            self._coordinator_announced.clear()
            higher_alive = False

            for pid, addr in higher_peers:
                try:
                    resp, _ = send_request(
                        addr[0],
                        int(addr[1]),
                        {
                            "action": Actions.ELECTION,
                            "candidate_id": self.node_id,
                            "host": self.advertise_host,
                            "port": self.port,
                        },
                        timeout=1.0,
                    )
                    if str(resp.get("status", "")).upper() == "OK" and resp.get("alive"):
                        higher_alive = True
                        if resp.get("leader"):
                            ldr = resp["leader"]
                            self.primary_addr = (str(ldr[0]), int(ldr[1]))
                            self._leader_id = resp.get("leader_id")
                            self._coordinator_announced.set()
                            return False
                except Exception:
                    continue

            if higher_alive:
                # Esperar brevemente a que el par de mayor prioridad anuncie COORDINATOR
                if self._coordinator_announced.wait(timeout=2.0):
                    return False
                # Si el par de mayor prioridad respondió pero no anunció líder, verificar si sigue vivo
                if self._ping_addr(self.primary_addr, timeout=0.8) is not None:
                    return False

            # Ningún par de mayor prioridad está vivo -> esta instancia gana y se promueve
            self._promote_to_leader()
            return True

    def _promote_to_leader(self) -> None:
        """Promueve esta instancia a Líder/Primario y anuncia COORDINATOR a todos los pares."""
        self.is_standby = False
        self.primary_addr = self.self_addr
        self._leader_id = self.node_id
        # Evitar auto-envío en modo legacy si standby_addr apuntaba a nosotros mismos
        if self.standby_addr in (self.self_addr, (self.host, self.port)):
            self.standby_addr = None

        with self.locks.global_lock():
            self._seed_monitor_from_block_table()

        self._start_active_services()

        logger.warning(
            f"ELECCIÓN GANADA / PROMOCIÓN: '{self.node_id}' ({self.advertise_host}:{self.port}) "
            "asume el rol de LÍDER PRIMARIO del clúster."
        )

        # Difundir COORDINATOR a todos los demás pares conocidos
        announcement = {
            "action": Actions.COORDINATOR,
            "leader_id": self.node_id,
            "leader_host": self.advertise_host,
            "leader_port": self.port,
            "peers_map": self._get_peers_map(),
        }
        for target in self._get_replication_targets():
            threading.Thread(
                target=self._send_one_way,
                args=(target[0], int(target[1]), announcement, 1.5),
                daemon=True,
            ).start()

    @staticmethod
    def _send_one_way(host: str, port: int, header: dict[str, Any], timeout: float) -> None:
        try:
            send_request(host, port, header, timeout=timeout)
        except Exception:
            pass

    def _handle_register_peer(
        self, header: dict[str, Any], addr: Tuple[str, int]
    ) -> dict[str, Any]:
        peer_id = str(header.get("node_id", "")).strip()
        raw_host = str(header.get("host") or "").strip()
        peer_host = addr[0] if (not raw_host or raw_host == "0.0.0.0") else raw_host
        peer_port = int(header.get("port", 0))

        if not peer_id or peer_port <= 0:
            return make_error_response("EINVAL", "node_id y port requeridos en REGISTER_PEER")

        if self.is_standby:
            if self._ping_addr(self.primary_addr, timeout=0.8) is not None and self.primary_addr:
                return make_error_response(
                    "REDIRECT",
                    "Este nodo es candidato; redirigiendo al líder actual.",
                    extra={
                        "leader": [self.primary_addr[0], self.primary_addr[1]],
                        "peers": self._get_peer_addrs_list(),
                    },
                )
            if not self._run_bully_election() and self.primary_addr:
                return make_error_response(
                    "REDIRECT",
                    "Redirigiendo al líder electo.",
                    extra={
                        "leader": [self.primary_addr[0], self.primary_addr[1]],
                        "peers": self._get_peer_addrs_list(),
                    },
                )

        with self._peers_lock:
            self.peers[peer_id] = (peer_host, peer_port)

        with self.locks.global_lock():
            snapshot = self._build_full_snapshot()

        peers_map = self._get_peers_map()

        # Difundir la lista actualizada de pares a los demás candidatos
        update_msg = {
            "action": Actions.COORDINATOR,
            "leader_id": self.node_id,
            "leader_host": self.advertise_host,
            "leader_port": self.port,
            "peers_map": peers_map,
        }
        for target in self._get_replication_targets():
            if target != (peer_host, peer_port):
                threading.Thread(
                    target=self._send_one_way,
                    args=(target[0], int(target[1]), update_msg, 1.5),
                    daemon=True,
                ).start()

        logger.info(
            f"Par coordinador registrado: '{peer_id}' ({peer_host}:{peer_port}) | "
            f"total pares={len(self.peers)}"
        )
        return make_ok_response(
            {
                "leader_id": self.node_id,
                "leader": [self.advertise_host, self.port],
                "peers_map": peers_map,
                "snapshot": snapshot,
            },
            message="Par registrado y sincronizado",
        )

    def _handle_request_sync(
        self, header: dict[str, Any], addr: Tuple[str, int]
    ) -> dict[str, Any]:
        if self.is_standby:
            return make_error_response("STANDBY_READ_ONLY", "Solo el líder entrega snapshots")

        peer_id = str(header.get("node_id", "")).strip()
        raw_host = str(header.get("host") or "").strip()
        peer_port = int(header.get("port", 0))
        if peer_id and peer_port > 0:
            peer_host = addr[0] if (not raw_host or raw_host == "0.0.0.0") else raw_host
            with self._peers_lock:
                self.peers[peer_id] = (peer_host, peer_port)

        with self.locks.global_lock():
            snapshot = self._build_full_snapshot()

        return make_ok_response(
            {
                "leader_id": self.node_id,
                "leader": [self.advertise_host, self.port],
                "peers_map": self._get_peers_map(),
                "snapshot": snapshot,
            }
        )

    def _handle_election(
        self, header: dict[str, Any], addr: Tuple[str, int]
    ) -> dict[str, Any]:
        cand_id = str(header.get("candidate_id", "")).strip()
        raw_host = str(header.get("host") or "").strip()
        cand_port = int(header.get("port", 0))
        if cand_id and cand_port > 0:
            cand_host = addr[0] if (not raw_host or raw_host == "0.0.0.0") else raw_host
            with self._peers_lock:
                self.peers[cand_id] = (cand_host, cand_port)

        if not self.is_standby:
            return make_ok_response(
                {
                    "alive": True,
                    "leader_id": self.node_id,
                    "leader": [self.advertise_host, self.port],
                }
            )

        # Somos candidato con mayor prioridad: respondemos ALIVE y lanzamos nuestra elección
        threading.Thread(target=self._run_bully_election, daemon=True).start()
        return make_ok_response({"alive": True})

    def _handle_coordinator_announce(self, header: dict[str, Any]) -> dict[str, Any]:
        leader_id = str(header.get("leader_id", "")).strip()
        leader_host = str(header.get("leader_host", "")).strip()
        leader_port = int(header.get("leader_port", 0))
        self._merge_peers_map(header.get("peers_map"))

        if leader_host and leader_port > 0 and (leader_host, leader_port) != self.self_addr:
            was_leader = not self.is_standby
            self.is_standby = True
            self.primary_addr = (leader_host, leader_port)
            self._leader_id = leader_id or self._leader_id
            if leader_id:
                with self._peers_lock:
                    self.peers[leader_id] = (leader_host, leader_port)
            self._coordinator_announced.set()

            if was_leader and self.monitor is not None:
                try:
                    self.monitor.stop()
                except Exception:
                    pass
            if self.enable_election:
                self._start_leader_watcher()

            logger.info(
                f"Nuevo líder reconocido por '{self.node_id}': "
                f"'{leader_id}' ({leader_host}:{leader_port})."
            )

        return make_ok_response({"acknowledged": True})

    # ATENCIÓN DE CONEXIONES Y DESPACHO DE MENSAJES
    def _handle_connection(
        self, conn: socket.socket, addr: Tuple[str, int]
    ) -> None:
        with conn:
            conn.settimeout(15.0)
            try:
                try:
                    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass
                header, payload = recv_message(conn)
                response_header, response_payload = self.dispatch(header, payload, addr)
                send_message(conn, self._with_peers(response_header), response_payload)
            except (ConnectionError, ProtocolError) as exc:
                logger.warning(f"Error de protocolo desde {addr}: {exc}")
                try:
                    send_message(conn, make_error_response("EIO", str(exc)))
                except Exception:
                    pass
            except Exception as exc:
                logger.exception(f"Error interno procesando solicitud de {addr}: {exc}")
                try:
                    send_message(conn, make_error_response("EIO", str(exc)))
                except Exception:
                    pass

    def dispatch(
        self,
        header: dict[str, Any],
        payload: bytes,
        addr: Tuple[str, int],
    ) -> Tuple[dict[str, Any], bytes]:
        action = str(header.get("action") or header.get("type") or "").upper()

        if action == Actions.PING:
            data: dict[str, Any] = {
                "role": "STANDBY" if self.is_standby else "PRIMARY",
                "node_id": self.node_id,
                "peers_map": self._get_peers_map(),
            }
            if self.primary_addr:
                data["leader"] = [self.primary_addr[0], self.primary_addr[1]]
            return make_ok_response(data), b""

        if action == Actions.SYNC_META:
            return self._handle_sync_meta(header), b""

        if action == Actions.REGISTER_PEER:
            return self._handle_register_peer(header, addr), b""

        if action == Actions.REQUEST_SYNC:
            return self._handle_request_sync(header, addr), b""

        if action == Actions.ELECTION:
            return self._handle_election(header, addr), b""

        if action == Actions.COORDINATOR:
            return self._handle_coordinator_announce(header), b""

        if self.is_standby:
            # Si el líder actual sigue vivo, redirigir al cliente/DataNode hacia él
            if self._ping_addr(self.primary_addr, timeout=0.8) is not None and self.primary_addr:
                return (
                    make_error_response(
                        "REDIRECT",
                        "Este nodo opera como candidato; redirigiendo al líder vigente.",
                        extra={
                            "leader": [self.primary_addr[0], self.primary_addr[1]],
                            "peers": self._get_peer_addrs_list(),
                        },
                    ),
                    b"",
                )
            # El líder murió: ejecutar elección Bully (o promoción inmediata si no hay pares mayores)
            if not self._run_bully_election():
                if self.primary_addr and self.primary_addr != self.self_addr:
                    return (
                        make_error_response(
                            "REDIRECT",
                            "Elección resuelta; redirigiendo al nuevo líder.",
                            extra={
                                "leader": [self.primary_addr[0], self.primary_addr[1]],
                                "peers": self._get_peer_addrs_list(),
                            },
                        ),
                        b"",
                    )
                return (
                    make_error_response(
                        "STANDBY_READ_ONLY",
                        "Elección de líder en curso; reintente en breve.",
                        extra={"peers": self._get_peer_addrs_list()},
                    ),
                    b"",
                )

        handlers = {
            Actions.REGISTER_NODE: lambda: self._handle_register_node(header, addr),
            Actions.HEARTBEAT: lambda: self._handle_heartbeat(header),
            Actions.ALLOCATE_WRITE: lambda: self._handle_allocate_write(header),
            Actions.COMMIT_WRITE: lambda: self._handle_commit_write(header),
            Actions.GET_FILE_PLAN: lambda: self._handle_get_file_plan(header),
            Actions.FS_CMD: lambda: self._handle_fs_cmd(header),
        }

        handler = handlers.get(action)
        if handler is None:
            return make_error_response("EINVAL", f"Acción no soportada: {action}"), b""

        return handler(), b""

    # REGISTRO Y HEARTBEATS DE DATANODES
    def _handle_register_node(
        self, header: dict[str, Any], addr: Tuple[str, int]
    ) -> dict[str, Any]:
        node_id = str(header.get("node_id", "")).strip()
        raw_host = str(header.get("host") or "").strip()
        node_host = addr[0] if (not raw_host or raw_host == "0.0.0.0") else raw_host
        node_port = int(header.get("port", 0))
        capacity_mb = int(round(float(header.get("capacity_mb", 0))))
        existing_blocks = header.get("existing_blocks") or header.get("blocks") or []

        if not node_id or node_port <= 0:
            return make_error_response("EINVAL", "node_id y port son obligatorios")

        if not (MIN_CAPACITY_MB <= capacity_mb <= MAX_CAPACITY_MB):
            return make_error_response(
                "EINVAL",
                f"La capacidad ({capacity_mb} MB) debe estar entre "
                f"{MIN_CAPACITY_MB} y {MAX_CAPACITY_MB} MB",
            )

        with self.locks.global_lock():
            was_existing = self.block_table.has_node(node_id)
            frame_range = self.block_table.register_node(
                node_id=node_id,
                host=node_host,
                port=node_port,
                capacity_mb=capacity_mb,
                existing_blocks=existing_blocks,
            )
            if was_existing:
                self.inodes.mark_node_frames_validity(node_id, valid=True)

            if self.monitor is not None:
                self.monitor.register_node(
                    node_id=node_id,
                    host=node_host,
                    port=node_port,
                    capacity_mb=capacity_mb,
                )

            self._persist_and_replicate(
                "REGISTER_NODE",
                {
                    "node_id": node_id,
                    "host": node_host,
                    "port": node_port,
                    "capacity_mb": capacity_mb,
                    "frame_range": list(frame_range),
                    "existing_blocks": existing_blocks,
                },
            )

        # Auto-curación: si había archivos escritos en modo degradado, completar sus réplicas
        threading.Thread(
            target=self._re_replicate_under_replicated,
            args=(None,),
            name=f"AutoHeal-{node_id}",
            daemon=True,
        ).start()

        logger.info(
            f"DataNode registrado: {node_id} ({node_host}:{node_port}) | "
            f"{capacity_mb} MB | Marcos {frame_range[0]}..{frame_range[1]}"
        )
        return make_ok_response(
            {
                "node_id": node_id,
                "frame_start": frame_range[0],
                "frame_end": frame_range[1],
                "block_size_bytes": self.block_size,
            },
            message="DataNode registrado correctamente",
        )

    def _handle_heartbeat(self, header: dict[str, Any]) -> dict[str, Any]:
        node_id = str(header.get("node_id", "")).strip()
        if not node_id:
            return make_error_response("EINVAL", "Falta node_id en HEARTBEAT")

        with self.locks.global_lock():
            if not self.block_table.has_node(node_id):
                return make_error_response(
                    "NEED_REGISTER", f"El nodo '{node_id}' no está registrado."
                )

        used_mb = float(header.get("used_mb", 0.0))
        active_blocks = header.get("active_blocks", 0)
        if self.monitor is not None:
            self.monitor.record_heartbeat(
                node_id=node_id,
                used_mb=used_mb,
                active_blocks=active_blocks,
            )
        return make_ok_response({"timestamp": time.time()}, message="PONG")

    # TOLERANCIA A FALLOS: CAÍDA DE NODO + RE-REPLICACIÓN AUTOMÁTICA
    def _on_node_down(self, node_id: str, _snapshot: dict[str, Any]) -> None:
        """Apaga bit V=0 en las PTEs del nodo caído y dispara re-replicación en segundo plano."""
        with self.locks.global_lock():
            self.block_table.mark_node_down(node_id)
            updated_ptes = self.inodes.mark_node_frames_validity(node_id, valid=False)
            self._persist_and_replicate("NODE_DOWN", {"node_id": node_id})

        logger.warning(
            f"FALLO DETECTADO: DataNode '{node_id}' sin heartbeats -> marcado CAÍDO "
            f"({updated_ptes} PTEs actualizadas a V=0). Iniciando auto-reparación..."
        )
        threading.Thread(
            target=self._re_replicate_under_replicated,
            args=(node_id,),
            name=f"ReReplicator-{node_id}",
            daemon=True,
        ).start()

    def _on_node_up(self, node_id: str, _snapshot: dict[str, Any]) -> None:
        """Restaura estado ACTIVO, bit V=1 y dispara auto-curación de archivos sub-replicados."""
        with self.locks.global_lock():
            self.block_table.mark_node_up(node_id)
            updated_ptes = self.inodes.mark_node_frames_validity(node_id, valid=True)
            self._persist_and_replicate("NODE_UP", {"node_id": node_id})

        logger.info(
            f"RECUPERACIÓN: DataNode '{node_id}' volvió en línea "
            f"({updated_ptes} PTEs restauradas a V=1)."
        )
        threading.Thread(
            target=self._re_replicate_under_replicated,
            args=(None,),
            name=f"AutoHealUp-{node_id}",
            daemon=True,
        ).start()

    def _re_replicate_under_replicated(self, failed_node_id: Optional[str]) -> None:
        """Copia bloques sub-replicados desde nodos sobrevivientes hacia nodos sanos con espacio."""
        if not self._re_rep_lock.acquire(blocking=True):
            return
        try:
            with self.locks.global_lock():
                tasks = self.inodes.get_under_replicated_pages(self.replication_factor)

            if not tasks:
                return

            for task in tasks:
                src = task["healthy_replicas"][0]
                exclude_nodes = set(task["healthy_nodes"])
                if failed_node_id:
                    exclude_nodes.add(failed_node_id)

                for _ in range(task["missing_count"]):
                    with self.locks.global_lock():
                        dst = self.block_table.allocate_single_replica(
                            exclude_nodes=exclude_nodes,
                            page_num=task["page_num"],
                        )

                    if dst is None:
                        logger.warning(
                            f"Auto-reparación diferida para {task['path']} (página {task['page_num']}): "
                            "sin nodo alternativo con espacio libre; el archivo sigue accesible "
                            "mediante la réplica sobreviviente."
                        )
                        break

                    exclude_nodes.add(dst["node_id"])
                    try:
                        resp, _ = send_request(
                            src["host"],
                            int(src["port"]),
                            {
                                "action": Actions.REPLICATE_BLOCK,
                                "source_frame": src["frame"],
                                "target_frame": dst["frame"],
                                "target_host": dst["host"],
                                "target_port": int(dst["port"]),
                                "expected_sha256": src.get("checksum"),
                            },
                            timeout=15.0,
                        )
                        if str(resp.get("status", "")).upper() != "OK":
                            raise RuntimeError(
                                resp.get("error") or resp.get("message") or "error"
                            )
                    except Exception as exc:
                        logger.error(
                            f"Fallo re-replicando {task['path']} pág {task['page_num']} "
                            f"hacia {dst['node_id']}: {exc}"
                        )
                        with self.locks.global_lock():
                            self.block_table.release_frames([dst["frame"]])
                        continue

                    dead_frame = task["dead_frames"].pop(0) if task["dead_frames"] else None
                    with self.locks.global_lock():
                        new_pte = self.block_table.commit_single_replica(
                            frame_id=dst["frame"],
                            inode_id=task["inode_id"],
                            page_num=task["page_num"],
                            path=task["path"],
                            checksum=src.get("checksum"),
                            size=int(resp.get("size", src.get("size", 0))),
                            permissions=task["permissions"],
                        )
                        self.inodes.add_replica_pte(
                            inode_id=task["inode_id"],
                            page_num=task["page_num"],
                            new_pte=new_pte,
                            replace_dead_frame=dead_frame,
                        )
                        self._persist_and_replicate(
                            "REPLICATE_COMMIT",
                            {
                                "inode_id": task["inode_id"],
                                "path": task["path"],
                                "page_num": task["page_num"],
                                "new_frame": dst["frame"],
                                "old_frame": dead_frame,
                                "checksum": src.get("checksum"),
                                "size": int(resp.get("size", src.get("size", 0))),
                                "permissions": task["permissions"],
                            },
                        )

                    logger.info(
                        f"Auto-reparación exitosa: {task['path']} (página {task['page_num']}) "
                        f"copiada de {src['node_id']} (marco {src['frame']}) -> "
                        f"{dst['node_id']} (marco {dst['frame']})."
                    )
        finally:
            self._re_rep_lock.release()

    # FLUJO ATÓMICO DE ESCRITURA (ALLOCATE_WRITE -> COMMIT_WRITE)
    def _handle_allocate_write(self, header: dict[str, Any]) -> dict[str, Any]:
        raw_path = str(header.get("path", "")).strip()
        if not raw_path:
            return make_error_response("EINVAL", "Ruta destino vacía")
        remote_path = _normalize_dfs_path(raw_path)
        size_bytes = int(header.get("size_bytes", -1))
        permissions = str(header.get("permissions", "rw-"))

        if remote_path == "/":
            return make_error_response("EINVAL", "No se puede escribir un archivo en '/'")
        if size_bytes < 0:
            return make_error_response("EINVAL", "size_bytes no puede ser negativo")

        if "num_blocks" in header and header["num_blocks"] is not None:
            num_pages = int(header["num_blocks"])
        else:
            num_pages = 0 if size_bytes == 0 else math.ceil(size_bytes / self.block_size)

        with self.locks.global_lock():
            parent_path = posixpath.dirname(remote_path) or "/"
            parent_inode = self.inodes.get_inode(parent_path)
            if parent_inode is None or parent_inode.get("type") != "DIR":
                return make_error_response(
                    "ENOENT", f"El directorio padre '{parent_path}' no existe"
                )
            if "w" not in parent_inode.get("permissions", ""):
                return make_error_response(
                    "EACCES", f"Sin permiso de escritura (w) en '{parent_path}'"
                )

            existing = self.inodes.get_inode(remote_path)
            if existing is not None:
                if existing.get("type") == "DIR":
                    return make_error_response(
                        "EEXIST", f"'{remote_path}' es un directorio"
                    )
                if "w" not in existing.get("permissions", ""):
                    return make_error_response(
                        "EACCES",
                        f"'{remote_path}': permiso de escritura denegado (bit E=0)",
                    )

            try:
                allocations = self.block_table.allocate_blocks(
                    num_pages=num_pages,
                    replication_factor=self.replication_factor,
                    allow_degraded=self.allow_degraded_writes,
                )
            except NoSpaceError as exc:
                return make_error_response("ENOSPC", str(exc))
            except Exception as exc:
                return make_error_response("EIO", str(exc))

            txn_id = str(uuid.uuid4())
            pending = PendingAllocation(
                txn_id=txn_id,
                path=remote_path,
                size_bytes=size_bytes,
                permissions=permissions,
                allocations=allocations,
                expires_at=time.time() + self.allocation_ttl,
            )
            with self._tx_lock:
                self._pending_tx[txn_id] = pending

        plan = [
            {
                "page": page_idx,
                "targets": [
                    {
                        "frame": rep["frame"],
                        "node_id": rep["node_id"],
                        "host": rep["host"],
                        "port": rep["port"],
                    }
                    for rep in page_reps
                ],
            }
            for page_idx, page_reps in enumerate(allocations)
        ]

        eff_rf = min((len(p["targets"]) for p in plan), default=0)
        if num_pages > 0 and eff_rf < self.replication_factor:
            logger.warning(
                f"ALLOCATE_WRITE en modo degradado ({eff_rf} copia/bloque): "
                f"{remote_path} se re-replicará al reconectar otro nodo."
            )
        else:
            logger.info(
                f"ALLOCATE_WRITE txn={txn_id[:8]} | path={remote_path} | "
                f"{size_bytes} bytes ({num_pages} páginas x {eff_rf} réplicas)"
            )

        return make_ok_response(
            {
                "txn_id": txn_id,
                "tx_id": txn_id,
                "block_size_bytes": self.block_size,
                "num_pages": num_pages,
                "plan": plan,
                "allocations": allocations,
            },
            message="Bloques reservados",
        )

    def _handle_commit_write(self, header: dict[str, Any]) -> dict[str, Any]:
        txn_id = str(header.get("txn_id") or header.get("tx_id") or "").strip()

        with self._tx_lock:
            pending = self._pending_tx.pop(txn_id, None)
            already_done = pending is None and txn_id in self._committed_tx

        if already_done:
            return make_ok_response(message="Transacción ya confirmada previamente")

        if pending is None:
            return make_error_response(
                "EINVAL", "La transacción no existe o expiró por timeout"
            )

        blocks_meta = header.get("blocks")
        if isinstance(blocks_meta, list):
            blocks_sorted = sorted(blocks_meta, key=lambda b: int(b["page"]))
            checksums = [str(b.get("sha256", "")) for b in blocks_sorted]
            block_sizes = [int(b.get("size", 0)) for b in blocks_sorted]
        else:
            checksums = list(header.get("checksums", []))
            block_sizes = [
                min(
                    self.block_size,
                    max(0, pending.size_bytes - i * self.block_size),
                )
                for i in range(len(pending.allocations))
            ]

        if len(checksums) != len(pending.allocations):
            self._rollback_frames(pending.all_frame_ids())
            return make_error_response(
                "EINVAL",
                "La cantidad de bloques confirmados no coincide con las páginas reservadas",
            )

        old_frames_to_delete: list[int] = []

        with self.locks.global_lock():
            existing = self.inodes.get_inode(pending.path)
            if existing is not None:
                if "w" not in existing.get("permissions", ""):
                    self._rollback_frames(pending.all_frame_ids())
                    return make_error_response(
                        "EACCES", f"'{pending.path}': permiso de escritura denegado"
                    )
                old_inode_id = int(existing["inode_id"])
                with self.locks.write_inode(old_inode_id):
                    old_frames_to_delete = self.inodes.remove(pending.path)
                self.locks.remove_inode_lock(old_inode_id)

            page_table = self.block_table.commit_blocks(
                allocations=pending.allocations,
                checksums=checksums,
                permissions=pending.permissions,
                block_sizes=block_sizes,
                path=pending.path,
            )

            inode_data = self.inodes.create_file(
                path=pending.path,
                size_bytes=pending.size_bytes,
                page_table=page_table,
                permissions=pending.permissions,
            )

            self.block_table.bind_inode(
                frame_ids=pending.all_frame_ids(),
                inode_id=int(inode_data["inode_id"]),
                path=pending.path,
            )

            self._persist_and_replicate(
                "COMMIT_WRITE",
                {
                    "path": pending.path,
                    "size_bytes": pending.size_bytes,
                    "permissions": pending.permissions,
                    "allocations": pending.allocations,
                    "checksums": checksums,
                    "block_sizes": block_sizes,
                },
            )

        with self._tx_lock:
            self._committed_tx.append(txn_id)

        if old_frames_to_delete:
            self._rollback_frames(old_frames_to_delete)

        logger.info(
            f"COMMIT_WRITE txn={txn_id[:8]} | path={pending.path} "
            f"(inode={inode_data['inode_id']}, {pending.size_bytes} bytes)"
        )
        return make_ok_response({"inode": inode_data}, message="Archivo confirmado")

    # PLAN DE LECTURA CON FAILOVER AUTOMÁTICO (GET_FILE_PLAN)
    def _handle_get_file_plan(self, header: dict[str, Any]) -> dict[str, Any]:
        remote_path = _normalize_dfs_path(str(header.get("path", "")))

        with self.locks.global_lock():
            inode = self.inodes.get_inode(remote_path)
            if inode is None:
                return make_error_response("ENOENT", f"No existe '{remote_path}'")
            if inode.get("type") != "FILE":
                return make_error_response("EINVAL", f"'{remote_path}' es un directorio")

            inode_id = int(inode["inode_id"])
            with self.locks.read_inode(inode_id):
                try:
                    plan = self.inodes.build_read_plan(remote_path)
                except PermissionError as exc:
                    return make_error_response("EACCES", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("ENOENT", str(exc))
                except Exception as exc:
                    return make_error_response("EIO", str(exc))

        return make_ok_response(
            {
                "inode": plan["inode"],
                "pages": plan["pages"],
                "path": remote_path,
                "block_size_bytes": self.block_size,
            }
        )

    # COMANDOS DE METADATOS TIPO LINUX (FS_CMD)
    def _handle_fs_cmd(self, header: dict[str, Any]) -> dict[str, Any]:
        cmd = str(header.get("cmd", "")).strip().lower()
        raw_args = header.get("args", [])

        if cmd == "ls":
            detailed = False
            path = "/"
            if isinstance(raw_args, dict):
                path = _normalize_dfs_path(str(raw_args.get("path", "/")))
                detailed = bool(raw_args.get("detailed", False))
            else:
                for a in raw_args:
                    s = str(a)
                    if s.startswith("-"):
                        if "l" in s:
                            detailed = True
                    else:
                        path = _normalize_dfs_path(s)
            with self.locks.global_lock():
                try:
                    entries = self.inodes.list_dir(path, detailed=detailed)
                    return make_ok_response({"data": {"entries": entries}, "path": path})
                except PermissionError as exc:
                    return make_error_response("EACCES", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("ENOENT", str(exc))
                except Exception as exc:
                    return make_error_response("EINVAL", str(exc))

        if cmd == "mkdir":
            if isinstance(raw_args, dict):
                path = _normalize_dfs_path(str(raw_args.get("path", "")))
            elif raw_args:
                path = _normalize_dfs_path(str(raw_args[0]))
            else:
                return make_error_response("EINVAL", "mkdir requiere una ruta")

            with self.locks.global_lock():
                try:
                    dir_inode = self.inodes.mkdir(path)
                    self._persist_and_replicate(
                        "MKDIR", {"path": path, "permissions": dir_inode["permissions"]}
                    )
                    return make_ok_response({"inode": dir_inode}, message="Directorio creado")
                except PermissionError as exc:
                    return make_error_response("EACCES", str(exc))
                except FileExistsError as exc:
                    return make_error_response("EEXIST", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("ENOENT", str(exc))
                except Exception as exc:
                    return make_error_response("EINVAL", str(exc))

        if cmd == "rm":
            if isinstance(raw_args, dict):
                path = _normalize_dfs_path(str(raw_args.get("path", "")))
            elif raw_args:
                path = _normalize_dfs_path(str(raw_args[0]))
            else:
                return make_error_response("EINVAL", "rm requiere una ruta")

            frames_to_delete: list[int] = []
            with self.locks.global_lock():
                target = self.inodes.get_inode(path)
                if target is None:
                    return make_error_response("ENOENT", f"No existe '{path}'")
                target_id = int(target["inode_id"])
                try:
                    with self.locks.write_inode(target_id):
                        frames_to_delete = self.inodes.remove(path)
                    self.locks.remove_inode_lock(target_id)
                    self._persist_and_replicate("RM", {"path": path})
                except PermissionError as exc:
                    return make_error_response("EACCES", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("ENOENT", str(exc))
                except Exception as exc:
                    return make_error_response("EINVAL", str(exc))

            if frames_to_delete:
                self._rollback_frames(frames_to_delete)
            return make_ok_response({"removed": path}, message="Elemento eliminado")

        if cmd == "chmod":
            if isinstance(raw_args, dict):
                perms = str(raw_args.get("permissions", "")).strip()
                path = _normalize_dfs_path(str(raw_args.get("path", "")))
            elif len(raw_args) >= 2:
                perms = str(raw_args[0]).strip()
                path = _normalize_dfs_path(str(raw_args[1]))
            else:
                return make_error_response("EINVAL", "chmod requiere <rwx> <ruta>")

            with self.locks.global_lock():
                target = self.inodes.get_inode(path)
                if target is None:
                    return make_error_response("ENOENT", f"No existe '{path}'")
                target_id = int(target["inode_id"])
                try:
                    with self.locks.write_inode(target_id):
                        updated = self.inodes.chmod(path, perms)
                    self._persist_and_replicate(
                        "CHMOD", {"path": path, "permissions": perms}
                    )
                    return make_ok_response(
                        {"inode": updated}, message=f"Permisos actualizados a {perms}"
                    )
                except PermissionError as exc:
                    return make_error_response("EACCES", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("ENOENT", str(exc))
                except Exception as exc:
                    return make_error_response("EINVAL", str(exc))

        if cmd == "stat":
            virtual_offset: Optional[int] = None
            if isinstance(raw_args, dict):
                path = _normalize_dfs_path(str(raw_args.get("path", "")))
                if raw_args.get("virtual_offset") is not None:
                    virtual_offset = int(raw_args["virtual_offset"])
            elif raw_args:
                path = _normalize_dfs_path(str(raw_args[0]))
                if len(raw_args) >= 2:
                    try:
                        virtual_offset = int(str(raw_args[1]), 0)
                    except ValueError:
                        return make_error_response("EINVAL", "Offset virtual inválido")
            else:
                return make_error_response("EINVAL", "stat requiere una ruta")

            with self.locks.global_lock():
                try:
                    info = self.inodes.stat(path, virtual_offset=virtual_offset)
                    output = self.inodes.format_stat_output(info)
                    return make_ok_response({"output": output, "data": {"stat": info}})
                except PermissionError as exc:
                    return make_error_response("EACCES", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("ENOENT", str(exc))
                except Exception as exc:
                    return make_error_response("EINVAL", str(exc))

        if cmd in ("df", "nodes"):
            with self.locks.global_lock():
                mon_status = (
                    self.monitor.get_nodes_status() if self.monitor is not None else None
                )
                nodes_list = self.block_table.get_gui_nodes(mon_status)
                return make_ok_response({"data": {"nodes": nodes_list}})

        if cmd == "blocks":
            with self.locks.global_lock():
                frames_list = self.block_table.get_gui_frames()
                return make_ok_response({"data": {"frames": frames_list}})

        return make_error_response("EINVAL", f"Comando FS desconocido: {cmd}")

    # SINCRONIZACIÓN DE PARES (FAN-OUT FIFO), ROLLBACK Y GC
    def _handle_sync_meta(self, header: dict[str, Any]) -> dict[str, Any]:
        """Recibe replicación de WAL o snapshot en un candidato y detecta brechas de secuencia."""
        if not self.is_standby:
            return make_error_response(
                "EINVAL", "Solo los nodos candidatos aceptan SYNC_META"
            )
        self._merge_peers_map(header.get("peers_map"))
        entry = header.get("entry")
        snapshot = header.get("snapshot")
        need_resync = False

        with self.locks.global_lock():
            if snapshot is not None:
                if self.wal is not None:
                    self.wal.apply_replica_sync(snapshot=snapshot)
                self.block_table.load_from_dict(snapshot.get("block_table", {}))
                self.inodes.load_from_dict(snapshot.get("inodes", {}))

            if entry is not None:
                prev_seq = self.wal.seq if self.wal is not None else 0
                entry_seq = int(entry.get("seq", prev_seq + 1))

                if entry_seq <= prev_seq:
                    # Entrada duplicada ya aplicada
                    pass
                elif entry_seq > prev_seq + 1:
                    # Brecha detectada (ej. candidato se perdió entradas): pedir snapshot completo
                    need_resync = True
                else:
                    if self.wal is not None:
                        self.wal.apply_replica_sync(entry=entry)
                    self._apply_wal_entry(entry)

        if need_resync:
            threading.Thread(target=self._sync_from_leader, daemon=True).start()

        return make_ok_response(message="Metadatos sincronizados")

    def _persist_and_replicate(self, op: str, payload: dict[str, Any]) -> None:
        """Guarda en WAL, consolida snapshot periódico y encola envío FIFO a todos los pares."""
        if self.wal is None:
            return
        entry = self.wal.append(op, payload)

        snapshot: Optional[dict[str, Any]] = None
        if self.wal.ops_since_snapshot >= self.wal.snapshot_interval:
            snapshot = self.wal.save_snapshot(
                self.block_table.to_dict(), self.inodes.to_dict()
            )
            logger.info(f"Snapshot consolidado en disco (seq={self.wal.seq}).")

        if not self.is_standby:
            msg: dict[str, Any] = {
                "action": Actions.SYNC_META,
                "peers_map": self._get_peers_map(),
            }
            if snapshot is not None:
                msg["snapshot"] = snapshot
            else:
                msg["entry"] = entry
            self._standby_queue.put(msg)

    def _standby_sync_loop(self) -> None:
        """Envía entradas WAL y snapshots en orden FIFO a TODOS los coordinadores candidatos."""
        while True:
            msg = self._standby_queue.get()
            try:
                if msg is None:
                    break
                if not self._running.is_set() or self.is_standby:
                    continue
                for host, port in self._get_replication_targets():
                    try:
                        send_request(host, int(port), msg, timeout=1.5)
                    except Exception:
                        pass
            finally:
                self._standby_queue.task_done()

    def _rollback_frames(self, frame_ids: list[int]) -> None:
        """Libera marcos en la tabla global y ordena DELETE_BLOCK a los DataNodes."""
        if not frame_ids:
            return
        with self.locks.global_lock():
            targets = self.block_table.release_frames(frame_ids)

        for target in targets:
            if target.get("host") and target.get("port"):
                threading.Thread(
                    target=self._send_delete_block,
                    args=(target,),
                    daemon=True,
                ).start()

    @staticmethod
    def _send_delete_block(target: dict[str, Any]) -> None:
        try:
            send_request(
                str(target["host"]),
                int(target["port"]),
                {
                    "action": Actions.DELETE_BLOCK,
                    "frame": target["frame"],
                    "block_file": target["block_file"],
                },
                timeout=5.0,
            )
        except Exception as exc:
            logger.warning(
                f"No se pudo eliminar bloque huérfano {target.get('block_file')} "
                f"en {target.get('node_id')}: {exc}"
            )

    def _gc_loop(self) -> None:
        """Recolector de basura: libera reservas ALLOCATE_WRITE que expiraron sin COMMIT."""
        while self._running.is_set():
            time.sleep(5.0)
            now = time.time()
            expired_list: list[PendingAllocation] = []

            with self._tx_lock:
                expired_ids = [
                    tx_id
                    for tx_id, tx in self._pending_tx.items()
                    if tx.expires_at <= now
                ]
                for tx_id in expired_ids:
                    expired_list.append(self._pending_tx.pop(tx_id))

            for tx in expired_list:
                logger.warning(
                    f"GC: expiró transacción inconclusa txn={tx.txn_id[:8]} ({tx.path}); "
                    f"liberando {len(tx.all_frame_ids())} marcos."
                )
                self._rollback_frames(tx.all_frame_ids())


# PUNTO DE ENTRADA DEL COORDINADOR (MODO CLÁSICO O CON ELECCIÓN)
def main() -> int:
    parser = argparse.ArgumentParser(
        description="Servidor Coordinador del Sistema de Archivos Distribuido"
    )
    parser.add_argument("--config", "-C", default=None, help="Ruta al archivo config.json")
    parser.add_argument("--node-id", default=None, help="ID del coordinador (ej. nodo_1)")
    parser.add_argument("--host", default=None, help="IP de escucha (ej. 0.0.0.0 en LAN)")
    parser.add_argument("--advertise-host", default=None, help="IP real anunciada a pares/clientes")
    parser.add_argument("--port", type=int, default=None, help="Puerto TCP de escucha")
    parser.add_argument(
        "--standby",
        action="store_true",
        help="Ejecuta esta instancia como Coordinador candidato/Standby",
    )
    parser.add_argument(
        "--enable-election",
        action="store_true",
        help="Activa vigilancia periódica y elección Bully automática",
    )
    parser.add_argument(
        "--primary",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección del Coordinador primario o semilla del clúster",
    )
    parser.add_argument(
        "--standby-addr",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección del Coordinador Standby (modo clásico)",
    )
    parser.add_argument(
        "--metadata-dir",
        default=None,
        help="Directorio para WAL y snapshots (sobrescribe config.json)",
    )
    args = parser.parse_args()

    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        logger.error(f"Error de configuración: {exc}")
        return 2

    meta_cfg = cfg["metadata"]
    default_meta_dir = meta_cfg.get("dir", "coordinator_data")
    if args.metadata_dir:
        meta_dir = args.metadata_dir
    elif args.node_id:
        meta_dir = f"{default_meta_dir}_{args.node_id}"
    else:
        meta_dir = f"{default_meta_dir}_standby" if args.standby else default_meta_dir

    snapshot_interval = int(meta_cfg.get("snapshot_interval", 25))
    primary_addr = parse_addr(args.primary) if args.primary else cfg.coordinator_addr
    standby_addr = parse_addr(args.standby_addr) if args.standby_addr else cfg.standby_addr

    block_table = BlockTable(cfg)
    inodes = InodeManager(block_table, cfg)
    wal = WriteAheadLog(storage_dir=meta_dir, snapshot_interval=snapshot_interval)
    monitor = NodeMonitor(
        heartbeat_timeout=cfg.failure_timeout,
        check_interval=1.0,
    )

    server = CoordinatorServer(
        config=cfg,
        block_table=block_table,
        inodes=inodes,
        wal=wal,
        monitor=monitor,
        is_standby=args.standby,
        bind_host=args.host,
        bind_port=args.port,
        primary_addr=primary_addr,
        standby_addr=standby_addr,
        node_id=args.node_id,
        advertise_host=args.advertise_host,
        enable_election=args.enable_election,
    )

    def _signal_handler(_sig: int, _frame: Any) -> None:
        server.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    server.start(blocking=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())