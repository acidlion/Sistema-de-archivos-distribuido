"""
Tabla Global de Marcos Físicos y Bitmap de Espacio Libre.
Soporta rangos deterministas en recuperación WAL/Standby y escritura en modo
degradado (R_eff = min(R, nodos_activos)) cuando queda 1 solo equipo vivo.
"""
from __future__ import annotations

import math
from typing import Any, Optional

from common.mmu_bits import BIT_E, BIT_L, pack_pte, permissions_to_bits


class NoSpaceError(RuntimeError):
    """Se lanza cuando no hay marcos libres o nodos activos suficientes."""


class BlockTable:
    def __init__(self, config: Any = None) -> None:
        self.config = config
        # node_id -> {node_id, host, port, capacity_mb, start_frame, end_frame, alive}
        self.nodes: dict[str, dict[str, Any]] = {}
        self.total_frames: int = 0
        # Bitmap global a nivel de bit: 1 = ocupado/reservado, 0 = libre
        self.bitmap = bytearray()
        # frame_id -> metadatos del marco
        self.frames: dict[int, dict[str, Any]] = {}

    # OPERACIONES DE BITMAP
    def _expand_bitmap(self, new_total_frames: int) -> None:
        required_bytes = math.ceil(new_total_frames / 8)
        if len(self.bitmap) < required_bytes:
            self.bitmap.extend(b"\x00" * (required_bytes - len(self.bitmap)))

    def _is_frame_used(self, frame_id: int) -> bool:
        byte_idx = frame_id // 8
        bit_idx = frame_id % 8
        return bool((self.bitmap[byte_idx] >> bit_idx) & 1)

    def _set_frame_bit(self, frame_id: int, used: bool) -> None:
        byte_idx = frame_id // 8
        bit_idx = frame_id % 8
        if used:
            self.bitmap[byte_idx] |= 1 << bit_idx
        else:
            self.bitmap[byte_idx] &= ~(1 << bit_idx)

    # REGISTRO Y ESTADO DE NODOS
    def register_node(
        self,
        node_id: str,
        host: str,
        port: int,
        capacity_mb: int,
        existing_blocks: Optional[list[str]] = None,
        forced_frame_range: Optional[tuple[int, int]] = None,
    ) -> tuple[int, int]:
        """
        Asigna o recupera el rango contiguo de marcos físicos [start, end] para un DataNode.
        Si se pasa `forced_frame_range` (recuperación WAL / sincronización entre pares),
        respeta exactamente ese rango para mantener correspondencia 1:1 con el líder.
        """
        existing_blocks = existing_blocks or []

        if node_id in self.nodes:
            node = self.nodes[node_id]
            node["host"] = host
            node["port"] = int(port)
            node["alive"] = True
            return (int(node["start_frame"]), int(node["end_frame"]))

        if forced_frame_range is not None:
            start_frame = int(forced_frame_range[0])
            end_frame = int(forced_frame_range[1])
            self.total_frames = max(self.total_frames, end_frame + 1)
        else:
            start_frame = self.total_frames
            end_frame = start_frame + int(capacity_mb) - 1
            self.total_frames += int(capacity_mb)

        self._expand_bitmap(self.total_frames)

        self.nodes[node_id] = {
            "node_id": node_id,
            "host": host,
            "port": int(port),
            "capacity_mb": int(capacity_mb),
            "start_frame": start_frame,
            "end_frame": end_frame,
            "alive": True,
        }

        existing_set = set(existing_blocks)
        for fid in range(start_frame, end_frame + 1):
            blk_name = f"blk_{fid:05d}.bin"
            is_present = blk_name in existing_set or f"blk_{fid:05d}" in existing_set
            self.frames[fid] = {
                "frame_id": fid,
                "node_id": node_id,
                "block_file": blk_name,
                "status": "OCCUPIED" if is_present else "FREE",
                "inode_id": None,
                "path": None,
                "page_num": None,
                "role": None,  # 'PRIMARY' o 'REPLICA'
                "checksum": None,
                "size": 0,
            }
            if is_present:
                self._set_frame_bit(fid, True)

        return (start_frame, end_frame)

    def has_node(self, node_id: str) -> bool:
        return node_id in self.nodes

    def is_node_alive(self, node_id: str) -> bool:
        node = self.nodes.get(node_id)
        return bool(node and node.get("alive", False))

    def mark_node_down(self, node_id: str) -> list[int]:
        """Marca un DataNode como caído y retorna los IDs de marcos que le pertenecen."""
        node = self.nodes.get(node_id)
        if not node:
            return []
        node["alive"] = False
        return list(range(int(node["start_frame"]), int(node["end_frame"]) + 1))

    def mark_node_up(self, node_id: str) -> list[int]:
        """Marca un DataNode como activo nuevamente y retorna sus marcos."""
        node = self.nodes.get(node_id)
        if not node:
            return []
        node["alive"] = True
        return list(range(int(node["start_frame"]), int(node["end_frame"]) + 1))

    def get_node_of_frame(self, frame_id: int) -> Optional[str]:
        frame = self.frames.get(frame_id)
        return frame["node_id"] if frame else None

    # ASIGNACIÓN, CONFIRMACIÓN Y LIBERACIÓN DE MARCOS
    def _get_free_frames_by_node(
        self, exclude_nodes: Optional[set[str]] = None
    ) -> dict[str, list[int]]:
        excluded = exclude_nodes or set()
        free_by_node: dict[str, list[int]] = {}
        for node_id, info in self.nodes.items():
            if node_id in excluded or not info.get("alive", False):
                continue
            free_list = [
                fid
                for fid in range(int(info["start_frame"]), int(info["end_frame"]) + 1)
                if not self._is_frame_used(fid)
            ]
            if free_list:
                free_by_node[node_id] = free_list
        return free_by_node

    def allocate_blocks(
        self,
        num_pages: int,
        replication_factor: int = 2,
        allow_degraded: bool = True,
    ) -> list[list[dict[str, Any]]]:
        """
        Reserva marcos primarios y de réplica en nodos distintos de forma balanceada.
        Si `allow_degraded=True` y hay menos nodos activos que `replication_factor`
        (por ejemplo, solo queda 1 equipo conectado), reduce el factor efectivo a
        min(replication_factor, nodos_activos) para no bloquear escrituras; la
        auto-reparación restaurará el factor completo al reconectar otros equipos.
        """
        if num_pages == 0:
            return []

        free_by_node = self._get_free_frames_by_node()
        if not free_by_node:
            raise NoSpaceError("No hay DataNodes activos con espacio libre en el clúster.")

        if len(free_by_node) < replication_factor:
            if allow_degraded:
                effective_rf = len(free_by_node)
            else:
                raise NoSpaceError(
                    f"Nodos activos insuficientes ({len(free_by_node)}) para "
                    f"factor de replicación {replication_factor}."
                )
        else:
            effective_rf = replication_factor

        total_free = sum(len(v) for v in free_by_node.values())
        if total_free < num_pages * effective_rf:
            raise NoSpaceError("Espacio libre insuficiente en el clúster distribuido.")

        allocations: list[list[dict[str, Any]]] = []
        reserved_frames: list[int] = []

        try:
            for page_idx in range(num_pages):
                candidate_nodes = sorted(
                    [nid for nid, flist in free_by_node.items() if flist],
                    key=lambda nid: len(free_by_node[nid]),
                    reverse=True,
                )
                if not candidate_nodes:
                    raise NoSpaceError("Espacio libre agotado en todos los DataNodes activos.")

                page_rf = min(effective_rf, len(candidate_nodes)) if allow_degraded else effective_rf
                if len(candidate_nodes) < page_rf:
                    raise NoSpaceError(
                        "No hay suficientes nodos distintos con espacio libre para replicar."
                    )

                selected_nodes = candidate_nodes[:page_rf]
                page_allocs: list[dict[str, Any]] = []

                for rep_idx, nid in enumerate(selected_nodes):
                    fid = free_by_node[nid].pop(0)
                    self._set_frame_bit(fid, True)
                    reserved_frames.append(fid)

                    role = "PRIMARY" if rep_idx == 0 else "REPLICA"
                    self.frames[fid]["status"] = "RESERVED"
                    self.frames[fid]["page_num"] = page_idx
                    self.frames[fid]["role"] = role

                    node_info = self.nodes[nid]
                    page_allocs.append(
                        {
                            "frame": fid,
                            "frame_id": fid,
                            "node_id": nid,
                            "host": node_info["host"],
                            "port": int(node_info["port"]),
                            "block_file": self.frames[fid]["block_file"],
                            "role": role,
                            "page_num": page_idx,
                        }
                    )
                allocations.append(page_allocs)
        except Exception:
            for fid in reserved_frames:
                self._set_frame_bit(fid, False)
                self.frames[fid]["status"] = "FREE"
                self.frames[fid]["page_num"] = None
                self.frames[fid]["role"] = None
            raise

        return allocations

    def allocate_single_replica(
        self,
        exclude_nodes: set[str],
        page_num: int,
    ) -> Optional[dict[str, Any]]:
        """Reserva un único marco libre en un nodo activo distinto a `exclude_nodes`."""
        free_by_node = self._get_free_frames_by_node(exclude_nodes=exclude_nodes)
        if not free_by_node:
            return None

        best_node = max(free_by_node.keys(), key=lambda nid: len(free_by_node[nid]))
        fid = free_by_node[best_node][0]
        self._set_frame_bit(fid, True)

        self.frames[fid]["status"] = "RESERVED"
        self.frames[fid]["page_num"] = page_num
        self.frames[fid]["role"] = "REPLICA"

        node_info = self.nodes[best_node]
        return {
            "frame": fid,
            "frame_id": fid,
            "node_id": best_node,
            "host": node_info["host"],
            "port": int(node_info["port"]),
            "block_file": self.frames[fid]["block_file"],
            "role": "REPLICA",
            "page_num": page_num,
        }

    def commit_blocks(
        self,
        allocations: list[list[dict[str, Any]]],
        checksums: list[str],
        permissions: str = "rw-",
        block_sizes: Optional[list[int]] = None,
        path: Optional[str] = None,
    ) -> list[list[int]]:
        """
        Confirma la escritura de bloques, guarda hashes SHA-256 y tamaños,
        y construye la tabla de páginas (lista de PTEs empaquetadas).
        """
        perm_bits = permissions_to_bits(permissions)
        can_read = bool(perm_bits & BIT_L)
        can_write = bool(perm_bits & BIT_E)
        page_table: list[list[int]] = []

        for page_idx, page_replicas in enumerate(allocations):
            sha256_hash = checksums[page_idx] if page_idx < len(checksums) else None
            blk_size = (
                int(block_sizes[page_idx])
                if block_sizes is not None and page_idx < len(block_sizes)
                else 0
            )
            page_ptes: list[int] = []
            for rep_idx, rep in enumerate(page_replicas):
                fid = int(rep.get("frame", rep.get("frame_id")))
                self._set_frame_bit(fid, True)
                frame_entry = self.frames[fid]
                frame_entry["status"] = "OCCUPIED"
                frame_entry["checksum"] = sha256_hash
                frame_entry["size"] = blk_size
                frame_entry["page_num"] = page_idx
                frame_entry["role"] = rep.get("role") or ("PRIMARY" if rep_idx == 0 else "REPLICA")
                if path is not None:
                    frame_entry["path"] = path

                pte = pack_pte(
                    frame_num=fid,
                    valid=self.is_node_alive(frame_entry["node_id"]),
                    modified=False,
                    referenced=False,
                    read=can_read,
                    write=can_write,
                )
                page_ptes.append(pte)
            page_table.append(page_ptes)

        return page_table

    def commit_single_replica(
        self,
        frame_id: int,
        inode_id: int,
        page_num: int,
        path: str,
        checksum: Optional[str],
        size: int,
        permissions: str = "rw-",
    ) -> int:
        """Confirma un marco recién re-replicado y devuelve su PTE empaquetada."""
        perm_bits = permissions_to_bits(permissions)
        can_read = bool(perm_bits & BIT_L)
        can_write = bool(perm_bits & BIT_E)

        fid = int(frame_id)
        self._set_frame_bit(fid, True)
        frame = self.frames[fid]
        frame["status"] = "OCCUPIED"
        frame["inode_id"] = inode_id
        frame["path"] = path
        frame["page_num"] = page_num
        frame["role"] = "REPLICA"
        frame["checksum"] = checksum
        frame["size"] = int(size)

        return pack_pte(
            frame_num=fid,
            valid=self.is_node_alive(frame["node_id"]),
            modified=False,
            referenced=False,
            read=can_read,
            write=can_write,
        )

    def bind_inode(
        self,
        frame_ids: list[int],
        inode_id: int,
        path: Optional[str] = None,
    ) -> None:
        """Asocia los marcos físicos confirmados al inode_id y ruta del archivo."""
        for fid in frame_ids:
            if fid in self.frames:
                self.frames[fid]["inode_id"] = inode_id
                if path is not None:
                    self.frames[fid]["path"] = path

    def release_frames(self, frame_ids: list[int]) -> list[dict[str, Any]]:
        """
        Libera marcos en el bitmap y retorna la lista de bloques físicos a eliminar en DataNodes.
        """
        targets_to_delete: list[dict[str, Any]] = []
        for fid in frame_ids:
            if fid not in self.frames:
                continue
            frame_info = self.frames[fid]
            nid = frame_info["node_id"]
            node_info = self.nodes.get(nid, {})

            targets_to_delete.append(
                {
                    "frame": fid,
                    "frame_id": fid,
                    "node_id": nid,
                    "host": node_info.get("host"),
                    "port": node_info.get("port"),
                    "block_file": frame_info["block_file"],
                }
            )

            self._set_frame_bit(fid, False)
            frame_info["status"] = "FREE"
            frame_info["inode_id"] = None
            frame_info["path"] = None
            frame_info["page_num"] = None
            frame_info["role"] = None
            frame_info["checksum"] = None
            frame_info["size"] = 0

        return targets_to_delete

    # CONSULTAS, VISTAS CLI/GUI Y SERIALIZACIÓN
    def get_frame_location(self, frame_id: int) -> Optional[dict[str, Any]]:
        """Resuelve la ubicación física (DataNode y archivo .bin) de un marco."""
        frame = self.frames.get(frame_id)
        if not frame:
            return None
        node = self.nodes.get(frame["node_id"])
        if not node:
            return None
        return {
            "frame": frame_id,
            "frame_id": frame_id,
            "node_id": node["node_id"],
            "host": node["host"],
            "port": int(node["port"]),
            "alive": bool(node["alive"]),
            "block_file": frame["block_file"],
            "checksum": frame["checksum"],
            "size": int(frame.get("size", 0)),
            "role": frame["role"],
            "path": frame.get("path"),
            "page_num": frame.get("page_num"),
        }

    def get_gui_nodes(
        self, monitor_status: Optional[list[dict[str, Any]]] = None
    ) -> list[dict[str, Any]]:
        """
        Formatea la lista de nodos según el contrato de client/cli.py y client/gui.py:
        node_id, host, port, capacity_mb, used_mb, state ('ACTIVO' | 'CAIDO'), frame_start, frame_end.
        """
        mon_by_id = {m["node_id"]: m for m in (monitor_status or []) if "node_id" in m}
        result: list[dict[str, Any]] = []
        for nid, node in self.nodes.items():
            start, end = int(node["start_frame"]), int(node["end_frame"])
            used_frames = sum(1 for fid in range(start, end + 1) if self._is_frame_used(fid))
            alive = bool(node.get("alive", False))
            if nid in mon_by_id and mon_by_id[nid].get("status") == "DOWN":
                alive = False
            result.append(
                {
                    "node_id": nid,
                    "host": node["host"],
                    "port": int(node["port"]),
                    "capacity_mb": int(node["capacity_mb"]),
                    "used_mb": used_frames,
                    "free_mb": int(node["capacity_mb"]) - used_frames,
                    "state": "ACTIVO" if alive else "CAIDO",
                    "alive": alive,
                    "frame_start": start,
                    "frame_end": end,
                }
            )
        return result

    def get_gui_frames(self) -> list[dict[str, Any]]:
        """
        Formatea la tabla global de marcos para client/cli.py y client/gui.py:
        frame, node_id, state ('FREE' | 'PRIMARY' | 'REPLICA' | 'DOWN'), path?, page?.
        """
        frames_out: list[dict[str, Any]] = []
        for fid in sorted(self.frames.keys()):
            fr = self.frames[fid]
            nid = fr["node_id"]
            alive = self.is_node_alive(nid)
            if not alive:
                state = "DOWN"
            elif fr["status"] in ("OCCUPIED", "RESERVED"):
                state = "PRIMARY" if fr.get("role") == "PRIMARY" else "REPLICA"
            else:
                state = "FREE"

            entry: dict[str, Any] = {
                "frame": fid,
                "node_id": nid,
                "state": state,
            }
            if fr.get("path") is not None:
                entry["path"] = fr["path"]
            if fr.get("page_num") is not None:
                entry["page"] = fr["page_num"]
            frames_out.append(entry)
        return frames_out

    def get_summary(self) -> dict[str, Any]:
        """Retorna el resumen global del espacio y marcos."""
        used_frames = sum(1 for fid in range(self.total_frames) if self._is_frame_used(fid))
        free_frames = self.total_frames - used_frames
        return {
            "total_frames": self.total_frames,
            "used_frames": used_frames,
            "free_frames": free_frames,
            "bitmap_hex": self.bitmap.hex(),
            "nodes": self.get_gui_nodes(),
            "frames": self.get_gui_frames(),
        }

    def to_dict(self) -> dict[str, Any]:
        """Serializa el estado completo para snapshots del WAL."""
        return {
            "nodes": self.nodes,
            "total_frames": self.total_frames,
            "bitmap_hex": self.bitmap.hex(),
            "frames": {str(k): v for k, v in self.frames.items()},
        }

    def load_from_dict(self, data: dict[str, Any]) -> None:
        """Restaura el estado desde un snapshot."""
        self.nodes = data.get("nodes", {})
        self.total_frames = int(data.get("total_frames", 0))
        self.bitmap = bytearray.fromhex(data.get("bitmap_hex", ""))
        self.frames = {int(k): v for k, v in data.get("frames", {}).items()}


# Alias de compatibilidad
BlockTableManager = BlockTable