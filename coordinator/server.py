"""
coordinator/server.py
Servidor TCP multihilo del Coordinador (NameNode) y modo Standby con auto-promoción.
Orquesta:
  - Registro dinámico y heartbeats de DataNodes.
  - Transacciones atómicas de escritura (ALLOCATE_WRITE -> COMMIT_WRITE) + GC.
  - Resolución de planes de lectura con failover automático (GET_FILE_PLAN).
  - Comandos FS_CMD compatibles con client/api.py, client/cli.py y client/gui.py.
  - Invalidación de PTEs (V=0) y re-replicación automática (REPLICATE_BLOCK).
  - Recuperación completa desde WAL + Snapshots y replicación al Standby.
"""
from __future__ import annotations

import argparse
import logging
import math
import os
import posixpath
import signal
import socket
import sys
import threading
import time
import uuid
import queue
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
    ) -> None:
        self.config = config
        self.block_table = block_table
        self.inodes = inodes
        self.wal = wal
        self.monitor = monitor
        self.is_standby = is_standby

        self.primary_addr: Tuple[str, int] = primary_addr or config.coordinator_addr
        self.standby_addr: Tuple[str, int] = standby_addr or config.standby_addr

        if bind_host is not None:
            self.host = bind_host
        else:
            self.host = self.standby_addr[0] if is_standby else self.primary_addr[0]

        if bind_port is not None:
            self.port = int(bind_port)
        else:
            self.port = int(self.standby_addr[1] if is_standby else self.primary_addr[1])

        self.block_size: int = int(config.block_size)
        self.replication_factor: int = int(config.replication_factor)
        self.allocation_ttl: float = float(config.get("allocation_ttl_sec", 60))

        self.locks = LockManager()
        self._pending_tx: dict[str, PendingAllocation] = {}
        self._committed_tx: deque[str] = deque(maxlen=256)
        self._tx_lock = threading.Lock()
        self._promote_lock = threading.Lock()

        self._server_sock: Optional[socket.socket] = None
        self._running = threading.Event()
        self._gc_thread: Optional[threading.Thread] = None
        self._standby_queue: queue.Queue[Optional[dict[str, Any]]] = queue.Queue()
        self._standby_thread: Optional[threading.Thread] = None

        # Conectar callbacks de tolerancia a fallos en el monitor
        if self.monitor is not None:
            self.monitor.on_node_down = self._on_node_down
            self.monitor.on_node_up = self._on_node_up

    # ------------------------------------------------------------------
    # CICLO DE VIDA Y RECUPERACIÓN WAL/SNAPSHOT
    # ------------------------------------------------------------------
    def start(self, blocking: bool = True) -> None:
        """Recupera metadatos, abre el socket TCP e inicia monitor y GC."""
        self._recover_state()

        self._running.set()
        if not self.is_standby:
            self._start_active_services()

        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(64)
        self._server_sock.settimeout(0.5)
        self.port = int(self._server_sock.getsockname()[1])

        role_label = "STANDBY" if self.is_standby else "PRIMARIO"
        logger.info(f"Coordinador ({role_label}) escuchando en {self.host}:{self.port}")

        if blocking:
            self._accept_loop()
        else:
            threading.Thread(
                target=self._accept_loop, name=f"Coordinator-{role_label}", daemon=True
            ).start()

    def _start_active_services(self) -> None:
     if self.monitor is not None:
         self.monitor.start()
     if self._gc_thread is None or not self._gc_thread.is_alive():
         self._gc_thread = threading.Thread(
             target=self._gc_loop, name="GarbageCollector", daemon=True
         )
         self._gc_thread.start()
     if self._standby_thread is None or not self._standby_thread.is_alive():
         self._standby_thread = threading.Thread(
             target=self._standby_sync_loop, name="StandbyReplicator", daemon=True
         )
         self._standby_thread.start()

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
     logger.info("Deteniendo servidor Coordinador...")
     self._running.clear()
     self._standby_queue.put(None)
     if self._standby_thread is not None and self._standby_thread.is_alive():
         self._standby_thread.join(timeout=1.5)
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

                # Sincronizar nodos recuperados con el monitor
                if self.monitor is not None:
                    for nid, node in self.block_table.nodes.items():
                        self.monitor.register_node(
                            node_id=nid,
                            host=node["host"],
                            port=int(node["port"]),
                            capacity_mb=float(node["capacity_mb"]),
                        )

            logger.info(
                f"Estado recuperado desde persistencia: "
                f"snapshot={'sí' if snapshot else 'no'}, "
                f"{len(entries)} entradas WAL reproducidas, "
                f"{len(self.block_table.nodes)} nodo(s), "
                f"{len(self.inodes.inodes)} i-nodo(s)."
            )
        except Exception as exc:
            logger.exception(f"Error durante recuperación de metadatos: {exc}")

    def _apply_wal_entry(self, entry: dict[str, Any]) -> None:
        """Reproduce de forma determinista una entrada WAL sobre block_table e inodes."""
        op = str(entry.get("op", "")).upper()
        p = entry.get("payload") or {}

        try:
            if op == "REGISTER_NODE":
             fr = p.get("frame_range")
             forced = (int(fr[0]), int(fr[1])) if isinstance(fr, (list, tuple)) and len(fr) == 2 else None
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

    # ------------------------------------------------------------------
    # ATENCIÓN DE CONEXIONES Y DESPACHO DE MENSAJES
    # ------------------------------------------------------------------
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
                send_message(conn, response_header, response_payload)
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

    def _try_auto_promote(self) -> bool:
        """
        Si esta instancia es Standby y el Primario no responde a PING,
        se auto-promueve a Coordinador PRIMARIO para mantener disponibilidad.
        """
        with self._promote_lock:
            if not self.is_standby:
                return True
            try:
                resp, _ = send_request(
                    self.primary_addr[0],
                    int(self.primary_addr[1]),
                    {"action": Actions.PING},
                    timeout=1.0,
                )
                if str(resp.get("status", "")).upper() == "OK":
                    return False
            except Exception:
                pass

            self.is_standby = False
            with self.locks.global_lock():
                if self.monitor is not None:
                    for nid, node in self.block_table.nodes.items():
                        self.monitor.register_node(
                            node_id=nid,
                            host=node["host"],
                            port=int(node["port"]),
                            capacity_mb=float(node["capacity_mb"]),
                        )
            self._start_active_services()
            logger.warning(
                "PROMOCIÓN AUTOMÁTICA: Coordinador primario caído; "
                "esta instancia Standby asume el rol de PRIMARIO."
            )
            return True

    def dispatch(
        self,
        header: dict[str, Any],
        payload: bytes,
        addr: Tuple[str, int],
    ) -> Tuple[dict[str, Any], bytes]:
        action = str(header.get("action") or header.get("type") or "").upper()

        if action == Actions.PING:
            return (
                make_ok_response({"role": "STANDBY" if self.is_standby else "PRIMARY"}),
                b"",
            )

        if action == Actions.SYNC_META:
            return self._handle_sync_meta(header), b""

        if self.is_standby:
            if not self._try_auto_promote():
                return (
                    make_error_response(
                        "STANDBY_READ_ONLY",
                        "Este nodo opera como Coordinador Standby; el primario sigue activo.",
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

    # ------------------------------------------------------------------
    # REGISTRO Y HEARTBEATS DE DATANODES
    # ------------------------------------------------------------------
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

    # ------------------------------------------------------------------
    # TOLERANCIA A FALLOS: CAÍDA DE NODO + RE-REPLICACIÓN AUTOMÁTICA
    # ------------------------------------------------------------------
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
        """Restaura estado ACTIVO y bit V=1 si un DataNode vuelve a responder."""
        with self.locks.global_lock():
            self.block_table.mark_node_up(node_id)
            updated_ptes = self.inodes.mark_node_frames_validity(node_id, valid=True)
            self._persist_and_replicate("NODE_UP", {"node_id": node_id})

        logger.info(
            f"RECUPERACIÓN: DataNode '{node_id}' volvió en línea "
            f"({updated_ptes} PTEs restauradas a V=1)."
        )

    def _re_replicate_under_replicated(self, failed_node_id: str) -> None:
        """Copia bloques sub-replicados desde nodos sobrevivientes hacia nodos sanos con espacio."""
        with self.locks.global_lock():
            tasks = self.inodes.get_under_replicated_pages(self.replication_factor)

        if not tasks:
            return

        for task in tasks:
            src = task["healthy_replicas"][0]
            exclude_nodes = set(task["healthy_nodes"])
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
                        raise RuntimeError(resp.get("error") or resp.get("message") or "error")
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

    # ------------------------------------------------------------------
    # FLUJO ATÓMICO DE ESCRITURA (ALLOCATE_WRITE -> COMMIT_WRITE)
    # ------------------------------------------------------------------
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

        logger.info(
            f"ALLOCATE_WRITE txn={txn_id[:8]} | path={remote_path} | "
            f"{size_bytes} bytes ({num_pages} páginas x {self.replication_factor} réplicas)"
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

        # Soporta formato de client/api.py (`blocks: [{page, sha256, size, frames}]`)
        # y formato simplificado (`checksums: [str]`)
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

    # ------------------------------------------------------------------
    # PLAN DE LECTURA CON FAILOVER AUTOMÁTICO (GET_FILE_PLAN)
    # ------------------------------------------------------------------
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

    # ------------------------------------------------------------------
    # COMANDOS DE METADATOS TIPO LINUX (FS_CMD)
    # ------------------------------------------------------------------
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

    # ------------------------------------------------------------------
    # SINCRONIZACIÓN STANDBY, ROLLBACK Y GARBAGE COLLECTOR
    # ------------------------------------------------------------------
    def _handle_sync_meta(self, header: dict[str, Any]) -> dict[str, Any]:
        """Recibe replicación de WAL o snapshot en el Coordinador Standby y actualiza RAM."""
        if not self.is_standby:
            return make_error_response(
                "EINVAL", "Solo el Coordinador Standby acepta SYNC_META"
            )
        entry = header.get("entry")
        snapshot = header.get("snapshot")

        with self.locks.global_lock():
            if self.wal is not None:
                self.wal.apply_replica_sync(entry=entry, snapshot=snapshot)
            if snapshot is not None:
                self.block_table.load_from_dict(snapshot.get("block_table", {}))
                self.inodes.load_from_dict(snapshot.get("inodes", {}))
            if entry is not None:
                self._apply_wal_entry(entry)

        return make_ok_response(message="Metadatos sincronizados en Standby")

    def _persist_and_replicate(self, op: str, payload: dict[str, Any]) -> None:
     """Guarda en WAL, consolida snapshot periódico y encola envío FIFO al Standby."""
     if self.wal is None:
         return
     entry = self.wal.append(op, payload)

     snapshot: Optional[dict[str, Any]] = None
     if self.wal.ops_since_snapshot >= self.wal.snapshot_interval:
         snapshot = self.wal.save_snapshot(
             self.block_table.to_dict(), self.inodes.to_dict()
         )
         logger.info(f"Snapshot consolidado en disco (seq={self.wal.seq}).")

     if self.standby_addr and not self.is_standby:
         host, port = self.standby_addr
         if (host, int(port)) != (self.host, self.port):
             msg: dict[str, Any] = {"action": Actions.SYNC_META}
             if snapshot is not None:
                 msg["snapshot"] = snapshot
             else:
                 msg["entry"] = entry
             self._standby_queue.put(msg)

    def _standby_sync_loop(self) -> None:
     """Envía entradas WAL y snapshots al Standby en orden estricto FIFO."""
     while True:
         msg = self._standby_queue.get()
         try:
             if msg is None:
                 break
             if not self._running.is_set() or not self.standby_addr:
                 continue
             host, port = self.standby_addr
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


# ----------------------------------------------------------------------
# PUNTO DE ENTRADA DEL COORDINADOR
# ----------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(
        description="Servidor Coordinador del Sistema de Archivos Distribuido"
    )
    parser.add_argument("--config", "-C", default=None, help="Ruta al archivo config.json")
    parser.add_argument("--host", default=None, help="IP de escucha (ej. 0.0.0.0 en LAN)")
    parser.add_argument("--port", type=int, default=None, help="Puerto TCP de escucha")
    parser.add_argument(
        "--standby",
        action="store_true",
        help="Ejecuta esta instancia como Coordinador Standby",
    )
    parser.add_argument(
        "--primary",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección del Coordinador primario (útil al correr Standby en otra PC)",
    )
    parser.add_argument(
        "--standby-addr",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección del Coordinador Standby (útil al correr Primario en otra PC)",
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
    )

    def _signal_handler(_sig: int, _frame: Any) -> None:
        server.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    server.start(blocking=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())