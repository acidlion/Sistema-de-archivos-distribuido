from __future__ import annotations

import base64
import json
import socket
import struct
import threading
import time
from typing import Any

from datanode.storage import (
    BlockCorruptedError,
    BlockNotFoundError,
    BlockStorage,
    QuotaExceededError,
)


def send_frame(sock: socket.socket, payload: dict[str, Any]) -> None:
    """Envía un mensaje JSON prefijado con longitud de 4 bytes (big-endian)."""
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    header = struct.pack("!I", len(raw))
    sock.sendall(header + raw)


def _recv_exact(sock: socket.socket, length: int) -> bytes:
    """Lee exactamente `length` bytes del socket o lanza ConnectionError."""
    chunks: list[bytes] = []
    remaining = length
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("Conexión cerrada antes de completar la lectura.")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_frame(sock: socket.socket) -> dict[str, Any]:
    """Recibe un mensaje JSON prefijado con longitud de 4 bytes."""
    header = _recv_exact(sock, 4)
    (msg_len,) = struct.unpack("!I", header)
    if msg_len == 0:
        return {}
    body = _recv_exact(sock, msg_len)
    data = json.loads(body.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("El mensaje recibido no es un objeto JSON válido.")
    return data


class DataNodeAgent:
    """Servidor TCP de bloques y emisor periódico de heartbeats para un DataNode."""

    def __init__(
        self,
        node_id: str,
        storage: BlockStorage,
        host: str = "127.0.0.1",
        port: int = 9101,
        coordinator_host: str = "127.0.0.1",
        coordinator_port: int = 9000,
        heartbeat_interval: float = 2.0,
        request_timeout: float = 5.0,
    ) -> None:
        if not node_id:
            raise ValueError("node_id no puede estar vacío.")

        self.node_id = node_id
        self.storage = storage
        self.host = host
        self.port = int(port)
        self.coordinator_host = coordinator_host
        self.coordinator_port = int(coordinator_port)
        self.heartbeat_interval = float(heartbeat_interval)
        self.request_timeout = float(request_timeout)

        self._stop_event = threading.Event()
        self._server_sock: socket.socket | None = None
        self._server_thread: threading.Thread | None = None
        self._hb_thread: threading.Thread | None = None
        self._client_threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        self._registered = False

    def start(self, register_with_coordinator: bool = True) -> None:
        """Inicia el servidor TCP del DataNode y el hilo de heartbeats."""
        if self._server_thread and self._server_thread.is_alive():
            return

        self._stop_event.clear()

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(32)
        srv.settimeout(0.5)
        self._server_sock = srv

        self._server_thread = threading.Thread(
            target=self._accept_loop,
            name=f"datanode-srv-{self.node_id}",
            daemon=True,
        )
        self._server_thread.start()

        if register_with_coordinator:
            self.register_node()

        self._hb_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"datanode-hb-{self.node_id}",
            daemon=True,
        )
        self._hb_thread.start()

    def stop(self) -> None:
        """Detiene limpiamente el hilo de heartbeats y el servidor TCP."""
        self._stop_event.set()

        if self._server_sock is not None:
            try:
                self._server_sock.close()
            except OSError:
                pass
            self._server_sock = None

        if self._hb_thread and self._hb_thread.is_alive():
            self._hb_thread.join(timeout=2.0)

        if self._server_thread and self._server_thread.is_alive():
            self._server_thread.join(timeout=2.0)

        with self._lock:
            threads = list(self._client_threads)
        for t in threads:
            if t.is_alive():
                t.join(timeout=1.0)

    def build_heartbeat_payload(self) -> dict[str, Any]:
        """Construye el payload estándar del heartbeat con métricas reales del storage."""
        stats = self.storage.stats()
        return {
            "type": "HEARTBEAT",
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "capacity_mb": stats["quota_mb"],
            "used_mb": stats["used_mb"],
            "free_mb": stats["free_mb"],
            "active_blocks": stats["active_blocks"],
            "timestamp": time.time(),
        }

    def _send_to_coordinator(self, message: dict[str, Any]) -> dict[str, Any] | None:
        """Envía un mensaje al coordinador y devuelve su respuesta si existe."""
        try:
            with socket.create_connection(
                (self.coordinator_host, self.coordinator_port),
                timeout=self.request_timeout,
            ) as sock:
                sock.settimeout(self.request_timeout)
                send_frame(sock, message)
                return recv_frame(sock)
        except (OSError, ValueError, ConnectionError):
            return None

    def register_node(self) -> bool:
        """Registra este DataNode ante el coordinador."""
        stats = self.storage.stats()
        msg = {
            "type": "REGISTER_NODE",
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "capacity_mb": stats["quota_mb"],
            "used_mb": stats["used_mb"],
            "active_blocks": stats["active_blocks"],
            "blocks": stats["blocks"],
        }
        resp = self._send_to_coordinator(msg)
        ok = bool(resp and resp.get("status") in ("ok", "registered"))
        with self._lock:
            self._registered = ok
        return ok

    def send_heartbeat_once(self) -> bool:
        """Envía un único heartbeat al coordinador."""
        payload = self.build_heartbeat_payload()
        resp = self._send_to_coordinator(payload)
        if resp and resp.get("status") == "need_register":
            self.register_node()
            resp = self._send_to_coordinator(payload)
        return bool(resp and resp.get("status") in ("ok", "ack"))

    def _heartbeat_loop(self) -> None:
        """Bucle periódico de envío de heartbeats."""
        while not self._stop_event.is_set():
            self.send_heartbeat_once()
            if self._stop_event.wait(self.heartbeat_interval):
                break

    def _accept_loop(self) -> None:
        """Acepta conexiones TCP entrantes para operaciones de bloques."""
        while not self._stop_event.is_set():
            srv = self._server_sock
            if srv is None:
                break
            try:
                conn, _addr = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break

            t = threading.Thread(
                target=self._handle_client,
                args=(conn,),
                daemon=True,
            )
            with self._lock:
                self._client_threads.append(t)
            t.start()

    def _handle_client(self, conn: socket.socket) -> None:
        """Atiende una petición de bloque sobre la conexión TCP."""
        with conn:
            conn.settimeout(self.request_timeout)
            try:
                req = recv_frame(conn)
                resp = self.handle_request(req)
                send_frame(conn, resp)
            except Exception as exc:
                try:
                    send_frame(conn, {"status": "error", "error": str(exc)})
                except OSError:
                    pass

    def handle_request(self, req: dict[str, Any]) -> dict[str, Any]:
        """Procesa comandos de bloque contra `BlockStorage`."""
        op = str(req.get("op") or req.get("type") or req.get("command") or "").upper()
        block_id = req.get("block_id")

        if op in ("PUT_BLOCK", "WRITE_BLOCK", "STORE_BLOCK"):
            if not block_id or not isinstance(block_id, str):
                return {"status": "error", "error": "block_id inválido o ausente."}

            raw_b64 = req.get("data_b64")
            if not isinstance(raw_b64, str):
                return {"status": "error", "error": "data_b64 ausente o no es string."}

            try:
                data = base64.b64decode(raw_b64.encode("ascii"), validate=True)
            except Exception as exc:
                return {"status": "error", "error": f"Base64 inválido: {exc}"}

            expected_sha = req.get("sha256")
            try:
                info = self.storage.write_block(block_id, data, expected_sha256=expected_sha)
                return {"status": "ok", **info}
            except (QuotaExceededError, BlockCorruptedError, ValueError, TypeError) as exc:
                return {"status": "error", "error": str(exc)}

        if op in ("GET_BLOCK", "READ_BLOCK"):
            if not block_id or not isinstance(block_id, str):
                return {"status": "error", "error": "block_id inválido o ausente."}

            verify = bool(req.get("verify", True))
            try:
                data = self.storage.read_block(block_id, verify_integrity=verify)
                sha = self.storage.get_block_checksum(block_id)
                return {
                    "status": "ok",
                    "block_id": block_id,
                    "size_bytes": len(data),
                    "sha256": sha,
                    "data_b64": base64.b64encode(data).decode("ascii"),
                }
            except (BlockNotFoundError, BlockCorruptedError) as exc:
                return {"status": "error", "error": str(exc)}

        if op in ("DELETE_BLOCK", "REMOVE_BLOCK"):
            if not block_id or not isinstance(block_id, str):
                return {"status": "error", "error": "block_id inválido o ausente."}
            deleted = self.storage.delete_block(block_id)
            return {"status": "ok", "block_id": block_id, "deleted": deleted}

        if op in ("VERIFY_BLOCK", "CHECK_BLOCK"):
            if not block_id or not isinstance(block_id, str):
                return {"status": "error", "error": "block_id inválido o ausente."}
            valid = self.storage.verify_block(block_id)
            return {"status": "ok", "block_id": block_id, "valid": valid}

        if op in ("STATS", "STATUS", "LIST_BLOCKS"):
            return {"status": "ok", "node_id": self.node_id, **self.storage.stats()}

        return {"status": "error", "error": f"Operación no soportada: {op}"}