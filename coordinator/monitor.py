"""
coordinator/monitor.py
Vigila heartbeats de DataNodes, detecta caídas y recuperaciones, y dispara
callbacks para invalidación de PTEs (V=0) y re-replicación automática.
"""
from __future__ import annotations

import threading
import time
from typing import Any, Callable, Optional


OnNodeEventCallback = Callable[[str, dict[str, Any]], None]


class NodeMonitor:
    """Vigila heartbeats de DataNodes, detecta caídas y coordina re-replicación."""

    def __init__(
        self,
        heartbeat_timeout: float = 9.0,
        check_interval: float = 1.0,
        standby_node_id: Optional[str] = None,
        on_node_down: Optional[OnNodeEventCallback] = None,
        on_node_up: Optional[OnNodeEventCallback] = None,
    ) -> None:
        if heartbeat_timeout <= 0:
            raise ValueError("heartbeat_timeout debe ser mayor que 0.")
        if check_interval <= 0:
            raise ValueError("check_interval debe ser mayor que 0.")

        self.heartbeat_timeout = float(heartbeat_timeout)
        self.check_interval = float(check_interval)
        self.standby_node_id = standby_node_id
        self.on_node_down = on_node_down
        self.on_node_up = on_node_up

        self._nodes: dict[str, dict[str, Any]] = {}
        self._down_notified: set[str] = set()
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Inicia el hilo periódico de vigilancia de heartbeats."""
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._monitor_loop,
            name="coordinator-node-monitor",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Detiene el hilo de vigilancia de forma limpia."""
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        self._thread = None

    def set_standby_node(self, node_id: Optional[str]) -> None:
        with self._lock:
            self.standby_node_id = node_id

    @staticmethod
    def _coerce_block_count(active_blocks: Any) -> int:
        if isinstance(active_blocks, (list, tuple, set)):
            return len(active_blocks)
        try:
            return int(active_blocks)
        except (TypeError, ValueError):
            return 0

    def register_node(
        self, node_id: str, host: str, port: int, capacity_mb: float
    ) -> dict[str, Any]:
        """Registra o reactiva un DataNode en el monitor."""
        now = time.time()
        with self._lock:
            existing = self._nodes.get(node_id, {})
            used_mb = float(existing.get("used_mb", 0.0))
            active_blocks = int(existing.get("active_blocks", 0))

            record = {
                "node_id": node_id,
                "host": host,
                "port": int(port),
                "capacity_mb": float(capacity_mb),
                "used_mb": used_mb,
                "active_blocks": active_blocks,
                "status": "ONLINE",
                "state": "ACTIVO",
                "role": "STANDBY" if self.standby_node_id == node_id else "ACTIVE",
                "last_heartbeat": now,
                "registered_at": existing.get("registered_at", now),
            }
            self._nodes[node_id] = record
            self._down_notified.discard(node_id)
            return dict(record)

    def record_heartbeat(
        self, node_id: str, used_mb: float, active_blocks: Any
    ) -> dict[str, Any]:
        """Registra un heartbeat recibido y notifica si el nodo volvió tras una caída."""
        now = time.time()
        blk_count = self._coerce_block_count(active_blocks)
        recovered_snapshot: Optional[dict[str, Any]] = None

        with self._lock:
            was_down = (
                node_id in self._nodes and self._nodes[node_id].get("status") == "DOWN"
            )
            if node_id not in self._nodes:
                self._nodes[node_id] = {
                    "node_id": node_id,
                    "host": "127.0.0.1",
                    "port": 0,
                    "capacity_mb": 0.0,
                    "used_mb": float(used_mb),
                    "active_blocks": blk_count,
                    "status": "ONLINE",
                    "state": "ACTIVO",
                    "role": "STANDBY" if self.standby_node_id == node_id else "ACTIVE",
                    "last_heartbeat": now,
                    "registered_at": now,
                }
            else:
                node = self._nodes[node_id]
                node["used_mb"] = float(used_mb)
                node["active_blocks"] = blk_count
                node["last_heartbeat"] = now
                node["status"] = "ONLINE"
                node["state"] = "ACTIVO"
                node["role"] = "STANDBY" if self.standby_node_id == node_id else "ACTIVE"

            self._down_notified.discard(node_id)
            snapshot = dict(self._nodes[node_id])
            if was_down:
                recovered_snapshot = snapshot

        if recovered_snapshot is not None and self.on_node_up is not None:
            try:
                self.on_node_up(node_id, recovered_snapshot)
            except Exception:
                pass

        return snapshot

    def check_timeouts(self) -> list[dict[str, Any]]:
        """Evalúa qué nodos superaron el timeout y dispara `on_node_down`."""
        now = time.time()
        newly_down: list[tuple[str, dict[str, Any]]] = []

        with self._lock:
            for node_id, node in self._nodes.items():
                elapsed = now - float(node["last_heartbeat"])
                if elapsed > self.heartbeat_timeout:
                    if node.get("status") != "DOWN":
                        node["status"] = "DOWN"
                        node["state"] = "CAIDO"
                    if node_id not in self._down_notified:
                        self._down_notified.add(node_id)
                        newly_down.append((node_id, dict(node)))

        for node_id, snapshot in newly_down:
            if self.on_node_down is not None:
                try:
                    self.on_node_down(node_id, snapshot)
                except Exception:
                    pass

        return [snap for _nid, snap in newly_down]

    def get_nodes_status(self) -> list[dict[str, Any]]:
        """Devuelve el estado actual de todos los nodos registrados."""
        now = time.time()
        with self._lock:
            result: list[dict[str, Any]] = []
            for node_id, node in self._nodes.items():
                item = dict(node)
                item["seconds_since_heartbeat"] = round(
                    max(0.0, now - float(node["last_heartbeat"])), 3
                )
                item["state"] = "ACTIVO" if item.get("status") == "ONLINE" else "CAIDO"
                item["role"] = "STANDBY" if self.standby_node_id == node_id else "ACTIVE"
                result.append(item)
            return result

    def _monitor_loop(self) -> None:
        while not self._stop_event.is_set():
            self.check_timeouts()
            if self._stop_event.wait(self.check_interval):
                break


# Alias de compatibilidad
ClusterMonitor = NodeMonitor