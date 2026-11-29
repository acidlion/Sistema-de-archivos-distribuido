"""
Servidor TCP multihilo del Coordinador (NameNode) y modo Standby.
Orquesta:
  - Registro dinámico y heartbeats de DataNodes.
  - Transacciones atómicas de escritura (ALLOCATE_WRITE -> COMMIT_WRITE) y GC.
  - Resolución de planes de lectura con failover automático a réplicas activas.
  - Comandos de sistema de archivos (ls, ls -l, mkdir, rm, chmod, stat, df, blocks, nodes).
  - Sincronización WAL / Snapshots hacia el Coordinador Standby.
"""

import argparse
import json
import logging
import math
import os
import signal
import socket
import sys
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

# Permite ejecutar el script directamente desde la raíz del proyecto
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [Coordinator] %(message)s",
)
logger = logging.getLogger("CoordinatorServer")


@dataclass
class PendingAllocation:
    """Representa una reserva temporal de bloques antes de recibir COMMIT_WRITE."""
    tx_id: str
    path: str
    size_bytes: int
    permissions: str
    allocations: List[List[Dict[str, Any]]]  # Por página lógica: [primario, replica, ...]
    created_at: float = field(default_factory=time.time)
    expires_at: float = 0.0

    def all_frame_ids(self) -> List[int]:
        frames: List[int] = []
        for page_replicas in self.allocations:
            for item in page_replicas:
                frames.append(int(item["global_block_id"]))
        return frames


def load_runtime_config(config_path: str) -> Dict[str, Any]:
    """
    Carga config.json usando common.config_loader si ya está implementado
    por Integrante 4, o lee directamente el JSON con valores seguros por defecto.
    """
    defaults: Dict[str, Any] = {
        "block_size_bytes": 1048576,
        "shared_dir_name": "espacioCompartido",
        "min_node_capacity_mb": 50,
        "max_node_capacity_mb": 100,
        "replication_factor": 2,
        "coordinator_host": "0.0.0.0",
        "coordinator_port": 5000,
        "standby_host": "127.0.0.1",
        "standby_port": 5001,
        "heartbeat_interval_sec": 3,
        "node_timeout_sec": 9,
        "allocation_ttl_sec": 60,
    }
    try:
        from common.config_loader import load_config  # type: ignore
        loaded = load_config(config_path)
        defaults.update(loaded)
        return defaults
    except ImportError:
        if os.path.exists(config_path):
            with open(config_path, "r", encoding="utf-8") as f:
                defaults.update(json.load(f))
        return defaults


class CoordinatorServer:
    """Servidor TCP multihilo que coordina el sistema de archivos distribuido."""

    def __init__(
        self,
        config: Dict[str, Any],
        block_table: Any,
        inodes: Any,
        wal: Any,
        monitor: Any,
        is_standby: bool = False,
    ) -> None:
        self.config = config
        self.block_table = block_table
        self.inodes = inodes
        self.wal = wal
        self.monitor = monitor
        self.is_standby = is_standby

        self.host: str = (
            config.get("standby_host", "0.0.0.0")
            if is_standby
            else config.get("coordinator_host", "0.0.0.0")
        )
        self.port: int = int(
            config.get("standby_port", 5001)
            if is_standby
            else config.get("coordinator_port", 5000)
        )

        self.block_size: int = int(config.get("block_size_bytes", 1048576))
        self.replication_factor: int = int(config.get("replication_factor", 2))
        self.allocation_ttl: float = float(config.get("allocation_ttl_sec", 60))

        self.locks = LockManager()
        self._pending_tx: Dict[str, PendingAllocation] = {}
        self._tx_lock = threading.Lock()

        self._server_sock: Optional[socket.socket] = None
        self._running = threading.Event()
        self._gc_thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------------
    # CICLO DE VIDA DEL SERVIDOR
    # ------------------------------------------------------------------
    def start(self) -> None:
        """Inicia la recuperación desde WAL/Snapshot, el monitor, el GC y el socket TCP."""
        self._recover_state()

        self._running.set()
        if not self.is_standby and self.monitor is not None:
            self.monitor.start()

        if not self.is_standby:
            self._gc_thread = threading.Thread(
                target=self._gc_loop, name="GarbageCollector", daemon=True
            )
            self._gc_thread.start()

        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(64)
        self._server_sock.settimeout(1.0)

        role_label = "STANDBY" if self.is_standby else "PRIMARIO"
        logger.info(f"Coordinador ({role_label}) escuchando en {self.host}:{self.port}")

        while self._running.is_set():
            try:
                client_sock, addr = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self._running.is_set():
                    break
                raise

            worker = threading.Thread(
                target=self._handle_connection,
                args=(client_sock, addr),
                daemon=True,
            )
            worker.start()

    def stop(self) -> None:
        """Detiene ordenadamente el servidor, el monitor y los hilos auxiliares."""
        logger.info("Deteniendo servidor Coordinador...")
        self._running.clear()
        if self.monitor is not None and not self.is_standby:
            try:
                self.monitor.stop()
            except Exception as exc:
                logger.warning(f"Error deteniendo monitor: {exc}")

        if self._server_sock is not None:
            try:
                self._server_sock.close()
            except OSError:
                pass

    def _recover_state(self) -> None:
        """Restaura metadatos desde disco si existen snapshots o entradas WAL previas."""
        if self.wal is None:
            return
        try:
            recovered = self.wal.load_recovery()
            if recovered:
                logger.info("Estado previo recuperado desde WAL/Snapshot.")
        except Exception as exc:
            logger.error(f"Error durante recuperación de metadatos: {exc}")

    # ------------------------------------------------------------------
    # ATENCIÓN DE CONEXIONES Y DESPACHO DE MENSAJES
    # ------------------------------------------------------------------
    def _handle_connection(
        self, conn: socket.socket, addr: Tuple[str, int]
    ) -> None:
        with conn:
            conn.settimeout(15.0)
            try:
                header, payload = recv_message(conn)
                response_header, response_payload = self.dispatch(header, payload, addr)
                send_message(conn, response_header, response_payload)
            except (ConnectionError, ProtocolError) as exc:
                logger.warning(f"Error de protocolo desde {addr}: {exc}")
                try:
                    err = make_error_response("PROTOCOL_ERROR", str(exc))
                    send_message(conn, err)
                except Exception:
                    pass
            except Exception as exc:
                logger.exception(f"Error interno procesando solicitud de {addr}: {exc}")
                try:
                    err = make_error_response("INTERNAL_ERROR", str(exc))
                    send_message(conn, err)
                except Exception:
                    pass

    def dispatch(
        self,
        header: Dict[str, Any],
        payload: bytes,
        addr: Tuple[str, int],
    ) -> Tuple[Dict[str, Any], bytes]:
        """Enruta cada acción del protocolo hacia su manejador correspondiente."""
        action = str(header.get("action", "")).upper()

        if action == Actions.PING:
            return make_ok_response({"role": "STANDBY" if self.is_standby else "PRIMARY"}), b""

        if action == Actions.SYNC_META:
            return self._handle_sync_meta(header), b""

        if self.is_standby:
            return (
                make_error_response(
                    "STANDBY_READ_ONLY",
                    "Este nodo opera como Coordinador Standby; dirija las solicitudes al primario.",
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
            return (
                make_error_response("UNKNOWN_ACTION", f"Acción no soportada: {action}"),
                b"",
            )

        return handler(), b""

    # ------------------------------------------------------------------
    # MANEJADORES DE NODOS (REGISTER & HEARTBEAT)
    # ------------------------------------------------------------------
    def _handle_register_node(
        self, header: Dict[str, Any], addr: Tuple[str, int]
    ) -> Dict[str, Any]:
        node_id = str(header.get("node_id", "")).strip()
        node_host = str(header.get("host") or addr[0])
        node_port = int(header.get("port", 0))
        capacity_mb = int(header.get("capacity_mb", 0))
        existing_blocks = header.get("existing_blocks", [])

        min_mb = int(self.config.get("min_node_capacity_mb", 50))
        max_mb = int(self.config.get("max_node_capacity_mb", 100))

        if not node_id or node_port <= 0:
            return make_error_response("INVALID_NODE", "node_id y port son obligatorios")

        if not (min_mb <= capacity_mb <= max_mb):
            return make_error_response(
                "INVALID_CAPACITY",
                f"La capacidad ({capacity_mb} MB) debe estar entre {min_mb} y {max_mb} MB",
            )

        with self.locks.global_lock():
            frame_range = self.block_table.register_node(
                node_id=node_id,
                host=node_host,
                port=node_port,
                capacity_mb=capacity_mb,
                existing_blocks=existing_blocks,
            )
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

    def _handle_heartbeat(self, header: Dict[str, Any]) -> Dict[str, Any]:
        node_id = str(header.get("node_id", "")).strip()
        if not node_id:
            return make_error_response("INVALID_NODE", "Falta node_id en HEARTBEAT")

        used_mb = float(header.get("used_mb", 0.0))
        active_blocks = header.get("active_blocks", [])

        if self.monitor is not None:
            self.monitor.record_heartbeat(
                node_id=node_id,
                used_mb=used_mb,
                active_blocks=active_blocks,
            )
        return make_ok_response({"timestamp": time.time()}, message="PONG")

    # ------------------------------------------------------------------
    # FLUJO ATÓMICO DE ESCRITURA (ALLOCATE_WRITE -> COMMIT_WRITE)
    # ------------------------------------------------------------------
    def _handle_allocate_write(self, header: Dict[str, Any]) -> Dict[str, Any]:
        remote_path = str(header.get("path", "")).strip()
        size_bytes = int(header.get("size_bytes", -1))
        permissions = str(header.get("permissions", "rw-"))

        if not remote_path.startswith("/") or remote_path == "/":
            return make_error_response("INVALID_PATH", "Ruta destino inválida para archivo")
        if size_bytes < 0:
            return make_error_response("INVALID_SIZE", "size_bytes no puede ser negativo")

        # Un archivo de 0 bytes reserva 1 bloque lógico vacío; >0 bytes ceil(size / block_size)
        num_pages = max(1, math.ceil(size_bytes / self.block_size))

        with self.locks.global_lock():
            # Validar que el directorio padre exista y tenga permiso de escritura 'w'
            parent_path = os.path.dirname(remote_path) or "/"
            parent_inode = self.inodes.get_inode(parent_path)
            if parent_inode is None or parent_inode.get("type") != "DIR":
                return make_error_response(
                    "NOT_FOUND", f"El directorio padre '{parent_path}' no existe"
                )
            if "w" not in parent_inode.get("permissions", ""):
                return make_error_response(
                    "PERMISSION_DENIED",
                    f"Sin permiso de escritura (w) en '{parent_path}'",
                )

            # Si el archivo ya existe, validar que tenga permiso 'w' para sobrescribir
            existing = self.inodes.get_inode(remote_path)
            if existing is not None:
                if existing.get("type") == "DIR":
                    return make_error_response(
                        "IS_DIRECTORY", f"'{remote_path}' es un directorio"
                    )
                if "w" not in existing.get("permissions", ""):
                    return make_error_response(
                        "PERMISSION_DENIED",
                        f"El archivo '{remote_path}' es de solo lectura (E=0)",
                    )

            try:
                allocations = self.block_table.allocate_blocks(
                    num_pages=num_pages,
                    replication_factor=self.replication_factor,
                )
            except Exception as exc:
                return make_error_response("NO_SPACE", str(exc))

            tx_id = str(uuid.uuid4())
            pending = PendingAllocation(
                tx_id=tx_id,
                path=remote_path,
                size_bytes=size_bytes,
                permissions=permissions,
                allocations=allocations,
                expires_at=time.time() + self.allocation_ttl,
            )
            with self._tx_lock:
                self._pending_tx[tx_id] = pending

        logger.info(
            f"Reserva ALLOCATE_WRITE tx={tx_id} | path={remote_path} | "
            f"{size_bytes} bytes ({num_pages} páginas x {self.replication_factor} réplicas)"
        )
        return make_ok_response(
            {
                "tx_id": tx_id,
                "block_size_bytes": self.block_size,
                "num_pages": num_pages,
                "allocations": allocations,
            },
            message="Bloques reservados",
        )

    def _handle_commit_write(self, header: Dict[str, Any]) -> Dict[str, Any]:
        tx_id = str(header.get("tx_id", "")).strip()
        checksums: List[str] = header.get("checksums", [])

        with self._tx_lock:
            pending = self._pending_tx.pop(tx_id, None)

        if pending is None:
            return make_error_response(
                "INVALID_TX", "La transacción no existe o expiró por timeout"
            )

        if len(checksums) != len(pending.allocations):
            self._rollback_frames(pending.all_frame_ids())
            return make_error_response(
                "CHECKSUM_MISMATCH",
                "La cantidad de checksums no coincide con las páginas reservadas",
            )

        old_frames_to_delete: List[int] = []

        with self.locks.global_lock():
            # Si existía una versión previa del archivo, obtener sus bloques viejos
            existing = self.inodes.get_inode(pending.path)
            if existing is not None:
                old_inode_id = int(existing["inode_id"])
                with self.locks.write_inode(old_inode_id):
                    old_frames_to_delete = self.inodes.remove(pending.path)
                self.locks.remove_inode_lock(old_inode_id)

            # Confirmar marcos en la tabla global y construir tabla de páginas PTE
            page_table = self.block_table.commit_blocks(
                allocations=pending.allocations,
                checksums=checksums,
                permissions=pending.permissions,
            )

            inode_data = self.inodes.create_file(
                path=pending.path,
                size_bytes=pending.size_bytes,
                page_table=page_table,
                permissions=pending.permissions,
            )

            # Asociar inode_id a los marcos recién confirmados
            self.block_table.bind_inode(
                frame_ids=pending.all_frame_ids(),
                inode_id=int(inode_data["inode_id"]),
            )

            self._persist_and_replicate(
                "COMMIT_WRITE",
                {
                    "path": pending.path,
                    "inode": inode_data,
                    "checksums": checksums,
                },
            )

        if old_frames_to_delete:
            self._rollback_frames(old_frames_to_delete)

        logger.info(
            f"Escritura confirmada COMMIT_WRITE tx={tx_id} | "
            f"path={pending.path} (inode={inode_data['inode_id']})"
        )
        return make_ok_response({"inode": inode_data}, message="Archivo confirmado")

    # ------------------------------------------------------------------
    # PLAN DE LECTURA CON FAILOVER AUTOMÁTICO (GET_FILE_PLAN)
    # ------------------------------------------------------------------
    def _handle_get_file_plan(self, header: Dict[str, Any]) -> Dict[str, Any]:
        remote_path = str(header.get("path", "")).strip()

        inode = self.inodes.get_inode(remote_path)
        if inode is None:
            return make_error_response("NOT_FOUND", f"No existe '{remote_path}'")
        if inode.get("type") != "FILE":
            return make_error_response("IS_DIRECTORY", f"'{remote_path}' es un directorio")

        inode_id = int(inode["inode_id"])
        with self.locks.read_inode(inode_id):
            inode = self.inodes.get_inode(remote_path)
            if inode is None:
                return make_error_response("NOT_FOUND", f"No existe '{remote_path}'")

            if "r" not in inode.get("permissions", ""):
                return make_error_response(
                    "PERMISSION_DENIED",
                    f"Permiso de lectura denegado (L=0) para '{remote_path}'",
                )

            try:
                plan = self.inodes.build_read_plan(remote_path)
            except Exception as exc:
                return make_error_response("READ_PLAN_ERROR", str(exc))

        return make_ok_response(
            {
                "inode_id": inode_id,
                "path": remote_path,
                "size_bytes": inode["size_bytes"],
                "block_size_bytes": self.block_size,
                "permissions": inode["permissions"],
                "pages": plan,
            }
        )

    # ------------------------------------------------------------------
    # COMANDOS DE METADATOS TIPO LINUX (FS_CMD)
    # ------------------------------------------------------------------
    def _handle_fs_cmd(self, header: Dict[str, Any]) -> Dict[str, Any]:
        cmd = str(header.get("cmd", "")).strip().lower()
        args: Dict[str, Any] = header.get("args", {})

        if cmd == "ls":
            path = str(args.get("path", "/"))
            detailed = bool(args.get("detailed", False))
            with self.locks.global_lock():
                try:
                    entries = self.inodes.list_dir(path, detailed=detailed)
                    return make_ok_response({"entries": entries, "path": path})
                except PermissionError as exc:
                    return make_error_response("PERMISSION_DENIED", str(exc))
                except FileNotFoundError as exc:
                    return make_error_response("NOT_FOUND", str(exc))
                except Exception as exc:
                    return make_error_response("CMD_ERROR", str(exc))

        if cmd == "mkdir":
            path = str(args.get("path", "")).strip()
            with self.locks.global_lock():
                try:
                    dir_inode = self.inodes.mkdir(path)
                    self._persist_and_replicate("MKDIR", {"path": path, "inode": dir_inode})
                    return make_ok_response({"inode": dir_inode}, message="Directorio creado")
                except PermissionError as exc:
                    return make_error_response("PERMISSION_DENIED", str(exc))
                except FileExistsError as exc:
                    return make_error_response("ALREADY_EXISTS", str(exc))
                except Exception as exc:
                    return make_error_response("CMD_ERROR", str(exc))

        if cmd == "rm":
            path = str(args.get("path", "")).strip()
            frames_to_delete: List[int] = []
            with self.locks.global_lock():
                target = self.inodes.get_inode(path)
                if target is None:
                    return make_error_response("NOT_FOUND", f"No existe '{path}'")
                target_id = int(target["inode_id"])
                try:
                    with self.locks.write_inode(target_id):
                        frames_to_delete = self.inodes.remove(path)
                    self.locks.remove_inode_lock(target_id)
                    self._persist_and_replicate("RM", {"path": path})
                except PermissionError as exc:
                    return make_error_response("PERMISSION_DENIED", str(exc))
                except Exception as exc:
                    return make_error_response("CMD_ERROR", str(exc))

            if frames_to_delete:
                self._rollback_frames(frames_to_delete)
            return make_ok_response({"removed": path}, message="Elemento eliminado")

        if cmd == "chmod":
            path = str(args.get("path", "")).strip()
            perms = str(args.get("permissions", "")).strip()
            with self.locks.global_lock():
                target = self.inodes.get_inode(path)
                if target is None:
                    return make_error_response("NOT_FOUND", f"No existe '{path}'")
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
                except Exception as exc:
                    return make_error_response("CMD_ERROR", str(exc))

        if cmd == "stat":
            path = str(args.get("path", "")).strip()
            virtual_offset = args.get("virtual_offset")
            with self.locks.global_lock():
                try:
                    info = self.inodes.stat(
                        path,
                        virtual_offset=(
                            int(virtual_offset) if virtual_offset is not None else None
                        ),
                    )
                    return make_ok_response({"stat": info})
                except FileNotFoundError as exc:
                    return make_error_response("NOT_FOUND", str(exc))
                except Exception as exc:
                    return make_error_response("CMD_ERROR", str(exc))

        if cmd in ("df", "blocks", "nodes"):
            with self.locks.global_lock():
                summary = self.block_table.get_summary()
                nodes_info = (
                    self.monitor.get_nodes_status()
                    if self.monitor is not None
                    else summary.get("nodes", [])
                )
                return make_ok_response(
                    {
                        "summary": summary,
                        "nodes": nodes_info,
                    }
                )

        return make_error_response("UNKNOWN_CMD", f"Comando FS desconocido: {cmd}")

    # ------------------------------------------------------------------
    # SINCRONIZACIÓN STANDBY, ROLLBACK Y GARBAGE COLLECTOR
    # ------------------------------------------------------------------
    def _handle_sync_meta(self, header: Dict[str, Any]) -> Dict[str, Any]:
        """Recibe replicación de WAL o snapshot en el Coordinador Standby."""
        if not self.is_standby:
            return make_error_response(
                "NOT_STANDBY", "Solo el Coordinador Standby acepta SYNC_META"
            )
        entry = header.get("entry")
        snapshot = header.get("snapshot")
        with self.locks.global_lock():
            if self.wal is not None:
                self.wal.apply_replica_sync(entry=entry, snapshot=snapshot)
        return make_ok_response(message="Metadatos sincronizados en Standby")

    def _persist_and_replicate(self, op: str, payload: Dict[str, Any]) -> None:
        """Guarda en WAL local y envía copia asíncrona al Coordinador Standby."""
        if self.wal is None:
            return
        entry = self.wal.append(op, payload)
        standby_host = self.config.get("standby_host")
        standby_port = self.config.get("standby_port")
        if standby_host and standby_port:
            threading.Thread(
                target=self._push_to_standby,
                args=(standby_host, int(standby_port), entry),
                daemon=True,
            ).start()

    def _push_to_standby(
        self, host: str, port: int, entry: Dict[str, Any]
    ) -> None:
        try:
            send_request(
                host,
                port,
                {"action": Actions.SYNC_META, "entry": entry},
                timeout=3.0,
            )
        except Exception:
            # Si el Standby no está encendido aún, el primario sigue operando sin bloquearse
            pass

    def _rollback_frames(self, frame_ids: List[int]) -> None:
        """Libera marcos en la tabla global y ordena DELETE_BLOCK a los DataNodes."""
        if not frame_ids:
            return
        with self.locks.global_lock():
            targets = self.block_table.release_frames(frame_ids)

        for target in targets:
            threading.Thread(
                target=self._send_delete_block,
                args=(target,),
                daemon=True,
            ).start()

    def _send_delete_block(self, target: Dict[str, Any]) -> None:
        try:
            send_request(
                target["host"],
                int(target["port"]),
                {
                    "action": Actions.DELETE_BLOCK,
                    "disk_file": target["disk_file"],
                    "global_block_id": target["global_block_id"],
                },
                timeout=5.0,
            )
        except Exception as exc:
            logger.warning(
                f"No se pudo eliminar bloque huérfano {target.get('disk_file')} "
                f"en {target.get('node_id')}: {exc}"
            )

    def _gc_loop(self) -> None:
        """Recolector de basura: libera reservas ALLOCATE_WRITE que nunca hicieron COMMIT."""
        while self._running.is_set():
            time.sleep(5.0)
            now = time.time()
            expired_list: List[PendingAllocation] = []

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
                    f"GC: expiró transacción inconclusa tx={tx.tx_id} ({tx.path}); "
                    f"liberando {len(tx.all_frame_ids())} marcos."
                )
                self._rollback_frames(tx.all_frame_ids())


# ----------------------------------------------------------------------
# PUNTO DE ENTRADA DEL COORDINADOR
# ----------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        description="Servidor Coordinador del Sistema de Archivos Distribuido"
    )
    parser.add_argument(
        "--config", default="config.json", help="Ruta al archivo config.json"
    )
    parser.add_argument("--host", default=None, help="IP de escucha (sobreescribe config)")
    parser.add_argument(
        "--port", type=int, default=None, help="Puerto TCP (sobreescribe config)"
    )
    parser.add_argument(
        "--standby",
        action="store_true",
        help="Ejecuta esta instancia como Coordinador Standby",
    )
    args = parser.parse_args()

    config = load_runtime_config(args.config)
    if args.host:
        key = "standby_host" if args.standby else "coordinator_host"
        config[key] = args.host
    if args.port:
        key = "standby_port" if args.standby else "coordinator_port"
        config[key] = args.port

    # Importación de los módulos de Integrante 1 e Integrante 3
    from coordinator.metadata.block_table import BlockTableManager  # type: ignore
    from coordinator.metadata.inodes import InodeManager  # type: ignore
    from coordinator.metadata.wal import WALManager  # type: ignore
    from coordinator.monitor import ClusterMonitor  # type: ignore

    block_table = BlockTableManager(config)
    inodes = InodeManager(block_table, config)
    wal = WALManager(block_table, inodes, config)
    monitor = ClusterMonitor(block_table, inodes, config)

    server = CoordinatorServer(
        config=config,
        block_table=block_table,
        inodes=inodes,
        wal=wal,
        monitor=monitor,
        is_standby=args.standby,
    )

    def _signal_handler(_sig: int, _frame: Any) -> None:
        server.stop()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    server.start()


if __name__ == "__main__":
    main()
