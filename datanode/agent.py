"""
Agente servidor TCP de bloques y emisor de heartbeats para un DataNode.
Usa el protocolo binario de common/protocol.py (sin Base64) y soporta:
  - Descubrimiento dinámico de pares coordinadores (`peers`) y seguimiento de `REDIRECT`.
  - PUT_BLOCK / GET_BLOCK / DELETE_BLOCK / VERIFY_BLOCK / STATS.
  - REPLICATE_BLOCK (re-replicación directa nodo-a-nodo).
  - Cierre limpio de hilos activos y ejecución directa por CLI.
"""
from __future__ import annotations

import argparse
import base64
import logging
import os
import signal
import socket
import sys
import threading
import time
from typing import Any, Optional, Tuple

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from common.config_loader import (
    MAX_CAPACITY_MB,
    MIN_CAPACITY_MB,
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
from datanode.storage import (
    BlockCorruptedError,
    BlockNotFoundError,
    BlockStorage,
    QuotaExceededError,
    normalize_block_id,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [DataNode] %(message)s",
)
logger = logging.getLogger("DataNodeAgent")


def detect_advertise_host(coordinator_host: str, coordinator_port: int) -> str:
    """
    Detecta la IP local que tiene ruta hacia el Coordinador.
    Si el Coordinador está en localhost, devuelve '127.0.0.1'.
    """
    if coordinator_host in ("127.0.0.1", "localhost", "::1"):
        return "127.0.0.1"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect((coordinator_host, int(coordinator_port)))
            local_ip = probe.getsockname()[0]
            if local_ip and local_ip != "0.0.0.0":
                return local_ip
    except OSError:
        pass
    return "127.0.0.1"


def _extract_block_id(req: dict[str, Any]) -> str:
    """Resuelve el identificador de bloque aceptando frame, block_id, disk_file o global_block_id."""
    for key in ("frame", "global_block_id", "block_id", "disk_file", "block_file"):
        val = req.get(key)
        if val is not None and val != "":
            return normalize_block_id(val)
    raise ValueError("Falta 'frame' o 'block_id' en la solicitud.")


class DataNodeAgent:
    """Servidor TCP de bloques y emisor periódico de heartbeats para un DataNode."""

    def __init__(
        self,
        node_id: str,
        storage: BlockStorage,
        host: str = "0.0.0.0",
        port: int = 6001,
        advertise_host: Optional[str] = None,
        coordinator_host: str = "127.0.0.1",
        coordinator_port: int = 5000,
        standby_host: Optional[str] = None,
        standby_port: Optional[int] = None,
        peer_addrs: Optional[list[Tuple[str, int]]] = None,
        heartbeat_interval: float = 3.0,
        request_timeout: float = 10.0,
    ) -> None:
        if not node_id or not str(node_id).strip():
            raise ValueError("node_id no puede estar vacío.")

        self.node_id = str(node_id).strip()
        self.storage = storage
        self.host = host
        self.port = int(port)
        self.coordinator_host = coordinator_host
        self.coordinator_port = int(coordinator_port)
        self.standby_host = standby_host
        self.standby_port = int(standby_port) if standby_port else None

        if advertise_host and advertise_host != "0.0.0.0":
            self.advertise_host = advertise_host
        elif host and host != "0.0.0.0":
            self.advertise_host = host
        else:
            self.advertise_host = detect_advertise_host(
                self.coordinator_host, self.coordinator_port
            )

        self.heartbeat_interval = float(heartbeat_interval)
        self.request_timeout = float(request_timeout)

        self._coord_addrs: list[Tuple[str, int]] = [
            (self.coordinator_host, self.coordinator_port)
        ]
        if self.standby_host and self.standby_port:
            standby_addr = (self.standby_host, self.standby_port)
            if standby_addr not in self._coord_addrs:
                self._coord_addrs.append(standby_addr)
        for p in peer_addrs or []:
            addr = (str(p[0]), int(p[1]))
            if addr[0] not in ("", "0.0.0.0") and addr[1] > 0 and addr not in self._coord_addrs:
                self._coord_addrs.append(addr)

        self._stop_event = threading.Event()
        self._server_sock: Optional[socket.socket] = None
        self._server_thread: Optional[threading.Thread] = None
        self._hb_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._active_handlers: set[threading.Thread] = set()
        self._registered = False

    def _learn_peers(self, peers: Any) -> None:
        """Agrega a la lista de coordinadores los pares anunciados por el líder."""
        if not isinstance(peers, list):
            return
        with self._lock:
            for item in peers:
                if isinstance(item, (list, tuple)) and len(item) == 2:
                    addr = (str(item[0]), int(item[1]))
                    if addr[0] not in ("", "0.0.0.0") and addr[1] > 0 and addr not in self._coord_addrs:
                        self._coord_addrs.append(addr)

    def _promote_coord_addr(self, addr: Tuple[str, int]) -> None:
        with self._lock:
            if addr in self._coord_addrs:
                self._coord_addrs.remove(addr)
            self._coord_addrs.insert(0, addr)

    # CICLO DE VIDA
    def start(self, register_with_coordinator: bool = True) -> None:
        """Inicia el servidor TCP del DataNode y el hilo de heartbeats."""
        if self._server_thread and self._server_thread.is_alive():
            return

        self._stop_event.clear()

        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.host, self.port))
        srv.listen(64)
        srv.settimeout(0.5)
        self._server_sock = srv
        self.port = int(srv.getsockname()[1])

        self._server_thread = threading.Thread(
            target=self._accept_loop,
            name=f"datanode-srv-{self.node_id}",
            daemon=True,
        )
        self._server_thread.start()

        logger.info(
            f"DataNode '{self.node_id}' escuchando en {self.host}:{self.port} "
            f"(anunciado como {self.advertise_host}:{self.port}) | "
            f"directorio={self.storage.base_dir} | cuota={int(round(self.storage.quota_mb()))} MB"
        )

        if register_with_coordinator:
            if not self.register_node():
                logger.warning(
                    "No se pudo registrar inicialmente con el Coordinador; "
                    "se reintentará automáticamente en los heartbeats."
                )

        self._hb_thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"datanode-hb-{self.node_id}",
            daemon=True,
        )
        self._hb_thread.start()

    def stop(self) -> None:
        """Detiene limpiamente el hilo de heartbeats, el servidor y los manejadores activos."""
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
            handlers = list(self._active_handlers)
        for t in handlers:
            if t.is_alive():
                t.join(timeout=2.0)

        logger.info(f"DataNode '{self.node_id}' detenido.")

    # COMUNICACIÓN CON COORDINADOR (REGISTER, HEARTBEAT, REDIRECT, PEERS)
    def _send_to_coordinator(self, header: dict[str, Any]) -> Optional[dict[str, Any]]:
        """Envía un mensaje al líder vigente, siguiendo REDIRECT y failover entre pares."""
        with self._lock:
            addrs = list(self._coord_addrs)

        tried: set[Tuple[str, int]] = set()
        idx = 0
        while idx < len(addrs):
            addr = addrs[idx]
            idx += 1
            if addr in tried:
                continue
            tried.add(addr)

            try:
                resp, _ = send_request(
                    addr[0], addr[1], header, timeout=min(self.request_timeout, 4.0)
                )
            except (ProtocolError, ConnectionError, OSError):
                continue

            self._learn_peers(resp.get("peers"))

            if str(resp.get("status", "")).upper() != "OK":
                code = resp.get("error_code")
                if code == "REDIRECT" and isinstance(resp.get("leader"), (list, tuple)):
                    ldr = (str(resp["leader"][0]), int(resp["leader"][1]))
                    self._promote_coord_addr(ldr)
                    if ldr not in tried:
                        addrs.insert(idx, ldr)
                    continue
                if code == "STANDBY_READ_ONLY":
                    with self._lock:
                        for candidate in self._coord_addrs:
                            if candidate not in tried and candidate not in addrs:
                                addrs.append(candidate)
                    continue

            self._promote_coord_addr(addr)
            return resp

        return None

    def build_heartbeat_payload(self) -> dict[str, Any]:
        """Construye el encabezado estándar de HEARTBEAT."""
        stats = self.storage.stats()
        return {
            "action": Actions.HEARTBEAT,
            "node_id": self.node_id,
            "host": self.advertise_host,
            "port": self.port,
            "capacity_mb": int(round(stats["quota_mb"])),
            "used_mb": stats["used_mb"],
            "free_mb": stats["free_mb"],
            "active_blocks": stats["active_blocks"],
            "timestamp": time.time(),
        }

    def register_node(self) -> bool:
        """Registra este DataNode ante el Coordinador reportando cuota y bloques locales."""
        stats = self.storage.stats()
        msg = {
            "action": Actions.REGISTER_NODE,
            "node_id": self.node_id,
            "host": self.advertise_host,
            "port": self.port,
            "capacity_mb": int(round(stats["quota_mb"])),
            "used_mb": stats["used_mb"],
            "active_blocks": stats["active_blocks"],
            "existing_blocks": stats["block_files"],
        }
        resp = self._send_to_coordinator(msg)
        ok = bool(resp and str(resp.get("status", "")).upper() == "OK")
        with self._lock:
            self._registered = ok
        if ok:
            logger.info(
                f"Registrado en Coordinador: marcos {resp.get('frame_start')}..{resp.get('frame_end')}"
            )
        elif resp:
            logger.warning(
                f"Registro rechazado por Coordinador: {resp.get('error') or resp.get('message')}"
            )
        return ok

    def send_heartbeat_once(self) -> bool:
        """Envía un heartbeat al Coordinador y re-registra si el Coordinador lo solicita."""
        with self._lock:
            is_reg = self._registered

        if not is_reg:
            if not self.register_node():
                return False

        payload = self.build_heartbeat_payload()
        resp = self._send_to_coordinator(payload)
        if resp is None:
            return False

        if (
            str(resp.get("status", "")).upper() == "ERROR"
            and resp.get("error_code") == "NEED_REGISTER"
        ):
            if self.register_node():
                resp = self._send_to_coordinator(payload)

        return bool(resp and str(resp.get("status", "")).upper() == "OK")

    def _heartbeat_loop(self) -> None:
        while not self._stop_event.is_set():
            self.send_heartbeat_once()
            if self._stop_event.wait(self.heartbeat_interval):
                break

    # SERVIDOR TCP DE BLOQUES
    def _accept_loop(self) -> None:
        while not self._stop_event.is_set():
            srv = self._server_sock
            if srv is None:
                break
            try:
                conn, _addr = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            worker = threading.Thread(
                target=self._handle_client,
                args=(conn,),
                daemon=True,
            )
            with self._lock:
                self._active_handlers.add(worker)
            worker.start()

    def _handle_client(self, conn: socket.socket) -> None:
        me = threading.current_thread()
        try:
            with conn:
                conn.settimeout(self.request_timeout)
                try:
                    try:
                        conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                    except OSError:
                        pass
                    req, payload = recv_message(conn)
                    resp_header, resp_payload = self.handle_request(req, payload)
                    send_message(conn, resp_header, resp_payload)
                except (ProtocolError, ConnectionError) as exc:
                    logger.warning(f"Error de protocolo en conexión entrante: {exc}")
                    try:
                        send_message(conn, make_error_response("EIO", str(exc)))
                    except Exception:
                        pass
                except Exception as exc:
                    logger.exception(f"Error interno procesando petición de bloque: {exc}")
                    try:
                        send_message(conn, make_error_response("EIO", str(exc)))
                    except Exception:
                        pass
        finally:
            with self._lock:
                self._active_handlers.discard(me)

    def handle_request(
        self,
        req: dict[str, Any],
        payload: bytes = b"",
    ) -> Tuple[dict[str, Any], bytes]:
        """Despacha acciones de bloque usando payload binario crudo."""
        op = str(
            req.get("action") or req.get("op") or req.get("type") or ""
        ).upper()

        if op == Actions.PING:
            return make_ok_response({"node_id": self.node_id}), b""

        if op in (Actions.PUT_BLOCK, "WRITE_BLOCK", "STORE_BLOCK"):
            return self._op_put_block(req, payload), b""

        if op in (Actions.GET_BLOCK, "READ_BLOCK"):
            return self._op_get_block(req)

        if op in (Actions.DELETE_BLOCK, "REMOVE_BLOCK"):
            return self._op_delete_block(req), b""

        if op in (Actions.VERIFY_BLOCK, "CHECK_BLOCK"):
            return self._op_verify_block(req), b""

        if op == Actions.REPLICATE_BLOCK:
            return self._op_replicate_block(req), b""

        if op in (Actions.STATS, "STATUS", "LIST_BLOCKS"):
            return make_ok_response({"node_id": self.node_id, **self.storage.stats()}), b""

        return make_error_response("EINVAL", f"Operación no soportada: {op}"), b""

    def _op_put_block(self, req: dict[str, Any], payload: bytes) -> dict[str, Any]:
        try:
            block_id = _extract_block_id(req)
        except ValueError as exc:
            return make_error_response("EINVAL", str(exc))

        data = payload
        if not data and isinstance(req.get("data_b64"), str):
            try:
                data = base64.b64decode(req["data_b64"].encode("ascii"), validate=True)
            except Exception as exc:
                return make_error_response("EINVAL", f"Base64 inválido: {exc}")

        declared_size = req.get("size")
        if declared_size is not None and len(data) != int(declared_size):
            return make_error_response(
                "EIO",
                f"Tamaño de bloque inconsistente: esperado {declared_size}, recibido {len(data)}",
            )

        expected_sha = req.get("sha256")
        try:
            info = self.storage.write_block(block_id, data, expected_sha256=expected_sha)
            if "frame" in req:
                info["frame"] = req["frame"]
            return make_ok_response(info, message="Bloque guardado")
        except QuotaExceededError as exc:
            return make_error_response("ENOSPC", str(exc))
        except BlockCorruptedError as exc:
            return make_error_response("EIO", str(exc))
        except (ValueError, TypeError) as exc:
            return make_error_response("EINVAL", str(exc))

    def _op_get_block(self, req: dict[str, Any]) -> Tuple[dict[str, Any], bytes]:
        try:
            block_id = _extract_block_id(req)
        except ValueError as exc:
            return make_error_response("EINVAL", str(exc)), b""

        verify = bool(req.get("verify", True))
        try:
            data = self.storage.read_block(block_id, verify_integrity=verify)
            sha = self.storage.get_block_checksum(block_id)
            resp_data: dict[str, Any] = {
                "block_id": block_id,
                "size": len(data),
                "size_bytes": len(data),
                "sha256": sha,
            }
            if "frame" in req:
                resp_data["frame"] = req["frame"]
            return make_ok_response(resp_data), data
        except BlockNotFoundError as exc:
            return make_error_response("ENOENT", str(exc)), b""
        except BlockCorruptedError as exc:
            return make_error_response("EIO", str(exc)), b""

    def _op_delete_block(self, req: dict[str, Any]) -> dict[str, Any]:
        try:
            block_id = _extract_block_id(req)
        except ValueError as exc:
            return make_error_response("EINVAL", str(exc))

        deleted = self.storage.delete_block(block_id)
        return make_ok_response({"block_id": block_id, "deleted": deleted})

    def _op_verify_block(self, req: dict[str, Any]) -> dict[str, Any]:
        try:
            block_id = _extract_block_id(req)
        except ValueError as exc:
            return make_error_response("EINVAL", str(exc))

        valid = self.storage.verify_block(block_id)
        return make_ok_response({"block_id": block_id, "valid": valid})

    def _op_replicate_block(self, req: dict[str, Any]) -> dict[str, Any]:
        """Copia un bloque entre dos DataNodes (modo PUSH o PULL) para restaurar replicación."""
        expected_sha = req.get("expected_sha256") or req.get("sha256")

        if req.get("target_host") and req.get("target_port"):
            src_raw = req.get("source_frame", req.get("frame", req.get("block_id")))
            dst_raw = req.get("target_frame", src_raw)
            if src_raw is None or dst_raw is None:
                return make_error_response("EINVAL", "Falta source_frame o target_frame en REPLICATE_BLOCK")

            try:
                src_id = normalize_block_id(src_raw)
                data = self.storage.read_block(src_id, verify_integrity=True)
                sha = self.storage.get_block_checksum(src_id)
                if expected_sha and sha != expected_sha:
                    return make_error_response(
                        "EIO",
                        f"Bloque origen {src_id} no coincide con el SHA-256 esperado",
                    )

                put_header: dict[str, Any] = {
                    "action": Actions.PUT_BLOCK,
                    "sha256": sha,
                    "size": len(data),
                }
                if isinstance(dst_raw, int):
                    put_header["frame"] = dst_raw
                else:
                    put_header["block_id"] = normalize_block_id(dst_raw)

                resp, _ = send_request(
                    str(req["target_host"]),
                    int(req["target_port"]),
                    put_header,
                    payload=data,
                    timeout=self.request_timeout,
                )
                if str(resp.get("status", "")).upper() != "OK":
                    return make_error_response(
                        resp.get("error_code", "EIO"),
                        f"Error replicando hacia destino: {resp.get('error') or resp.get('message')}",
                    )
                return make_ok_response(
                    {
                        "replicated": True,
                        "mode": "PUSH",
                        "source_frame": src_raw,
                        "target_frame": dst_raw,
                        "sha256": sha,
                        "size": len(data),
                    },
                    message="Bloque replicado correctamente",
                )
            except (BlockNotFoundError, BlockCorruptedError, ProtocolError, ValueError) as exc:
                return make_error_response("EIO", str(exc))

        if req.get("source_host") and req.get("source_port"):
            src_raw = req.get("source_frame", req.get("frame"))
            dst_raw = req.get("target_frame", src_raw)
            if src_raw is None or dst_raw is None:
                return make_error_response("EINVAL", "Falta source_frame o target_frame en REPLICATE_BLOCK")

            try:
                get_header: dict[str, Any] = {"action": Actions.GET_BLOCK}
                if isinstance(src_raw, int):
                    get_header["frame"] = src_raw
                else:
                    get_header["block_id"] = normalize_block_id(src_raw)

                resp, data = send_request(
                    str(req["source_host"]),
                    int(req["source_port"]),
                    get_header,
                    timeout=self.request_timeout,
                )
                if str(resp.get("status", "")).upper() != "OK":
                    return make_error_response(
                        resp.get("error_code", "EIO"),
                        f"Error leyendo origen en replicación: {resp.get('error') or resp.get('message')}",
                    )

                sha = expected_sha or resp.get("sha256")
                info = self.storage.write_block(dst_raw, data, expected_sha256=sha)
                return make_ok_response(
                    {
                        "replicated": True,
                        "mode": "PULL",
                        "source_frame": src_raw,
                        "target_frame": dst_raw,
                        **info,
                    },
                    message="Bloque replicado correctamente",
                )
            except (QuotaExceededError, BlockCorruptedError, ProtocolError, ValueError) as exc:
                code = "ENOSPC" if isinstance(exc, QuotaExceededError) else "EIO"
                return make_error_response(code, str(exc))

        return make_error_response(
            "EINVAL",
            "REPLICATE_BLOCK requiere (target_host, target_port) o (source_host, source_port)",
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Agente DataNode del Sistema de Archivos Distribuido"
    )
    parser.add_argument("--config", "-C", default=None, help="Ruta a config.json")
    parser.add_argument("--node-id", default=None, help="Identificador único del nodo (ej. nodo_1)")
    parser.add_argument("--host", default=None, help="IP de escucha local (default: config.json)")
    parser.add_argument(
        "--advertise-host",
        default=None,
        help="IP real anunciada al Coordinador y Clientes",
    )
    parser.add_argument("--port", type=int, default=None, help="Puerto TCP del DataNode")
    parser.add_argument(
        "--capacity",
        type=int,
        default=None,
        help=f"Capacidad de espacioCompartido en MB ({MIN_CAPACITY_MB}-{MAX_CAPACITY_MB})",
    )
    parser.add_argument(
        "--storage-dir",
        default=None,
        help="Ruta del directorio de almacenamiento (default: espacioCompartido)",
    )
    parser.add_argument(
        "--coordinator",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección del Coordinador primario o semilla",
    )
    parser.add_argument(
        "--standby",
        metavar="HOST:PUERTO",
        default=None,
        help="Dirección de respaldo del Coordinador",
    )
    args = parser.parse_args()

    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        logger.error(f"Error de configuración: {exc}")
        return 2

    dn_cfg = cfg["datanode"]
    bind_host = args.host or dn_cfg.get("host", "0.0.0.0")
    port = args.port or int(dn_cfg.get("port", 6001))
    capacity_mb = args.capacity if args.capacity is not None else int(cfg.capacity_mb)
    if not (MIN_CAPACITY_MB <= capacity_mb <= MAX_CAPACITY_MB):
        logger.error(
            f"La capacidad ({capacity_mb} MB) debe estar entre {MIN_CAPACITY_MB} y {MAX_CAPACITY_MB} MB."
        )
        return 2

    storage_dir = args.storage_dir or cfg.storage_dir
    node_id = args.node_id or f"nodo_{port}"

    coord_host, coord_port = (
        parse_addr(args.coordinator) if args.coordinator else cfg.coordinator_addr
    )
    standby_host, standby_port = (
        parse_addr(args.standby) if args.standby else cfg.standby_addr
    )

    adv_host = args.advertise_host
    if not adv_host:
        cfg_adv = dn_cfg.get("advertise_host")
        if cfg_adv and not (
            cfg_adv in ("127.0.0.1", "localhost", "0.0.0.0")
            and coord_host not in ("127.0.0.1", "localhost")
        ):
            adv_host = cfg_adv
        else:
            adv_host = detect_advertise_host(coord_host, coord_port)

    storage = BlockStorage(
        base_dir=storage_dir,
        quota_mb=capacity_mb,
        block_size_bytes=cfg.block_size,
    )
    agent = DataNodeAgent(
        node_id=node_id,
        storage=storage,
        host=bind_host,
        port=port,
        advertise_host=adv_host,
        coordinator_host=coord_host,
        coordinator_port=coord_port,
        standby_host=standby_host,
        standby_port=standby_port,
        heartbeat_interval=cfg.heartbeat_interval,
        request_timeout=cfg.client_timeout,
    )

    stop_signal = threading.Event()

    def _on_signal(_sig: int, _frame: Any) -> None:
        stop_signal.set()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    agent.start(register_with_coordinator=True)
    try:
        while not stop_signal.is_set():
            stop_signal.wait(0.5)
    finally:
        agent.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())