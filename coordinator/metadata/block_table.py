"""
Tabla Global de Marcos Físicos y Bitmap de Espacio Libre.
Implementa los contratos exactos invocados por coordinator/server.py.
"""

import math
from common.mmu_bits import pack_pte, permissions_to_bits, BIT_L, BIT_E


class BlockTable:
    def __init__(self):
        # Registro de nodos: node_id -> {host, port, capacity_mb, start_frame, end_frame, alive}
        self.nodes: dict[str, dict] = {}
        self.total_frames: int = 0
        # Bitmap global: 1 = ocupado, 0 = libre
        self.bitmap = bytearray()
        # Tabla global de marcos: frame_id -> metadatos del marco
        self.frames: dict[int, dict] = {}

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
            self.bitmap[byte_idx] |= (1 << bit_idx)
        else:
            self.bitmap[byte_idx] &= ~(1 << bit_idx)

    def register_node(
        self,
        node_id: str,
        host: str,
        port: int,
        capacity_mb: int,
        existing_blocks: list[str] | None = None,
    ) -> tuple[int, int]:
        """
        Asigna o recupera el rango contiguo de marcos físicos [start, end] para un DataNode.
        """
        existing_blocks = existing_blocks or []

        if node_id in self.nodes:
            node = self.nodes[node_id]
            node["host"] = host
            node["port"] = port
            node["alive"] = True
            return (node["start_frame"], node["end_frame"])

        start_frame = self.total_frames
        end_frame = start_frame + capacity_mb - 1
        self.total_frames += capacity_mb
        self._expand_bitmap(self.total_frames)

        self.nodes[node_id] = {
            "node_id": node_id,
            "host": host,
            "port": port,
            "capacity_mb": capacity_mb,
            "start_frame": start_frame,
            "end_frame": end_frame,
            "alive": True,
        }

        existing_set = set(existing_blocks)
        for fid in range(start_frame, end_frame + 1):
            blk_name = f"blk_{fid:05d}.bin"
            is_present = blk_name in existing_set
            self.frames[fid] = {
                "frame_id": fid,
                "node_id": node_id,
                "block_file": blk_name,
                "status": "OCCUPIED" if is_present else "FREE",
                "inode_id": None,
                "page_num": None,
                "role": None,  # 'PRIMARY' o 'REPLICA'
                "checksum": None,
            }
            if is_present:
                self._set_frame_bit(fid, True)

        return (start_frame, end_frame)

    def _get_free_frames_by_node(self) -> dict[str, list[int]]:
        free_by_node: dict[str, list[int]] = {}
        for node_id, info in self.nodes.items():
            if not info.get("alive", True):
                continue
            free_list = [
                fid
                for fid in range(info["start_frame"], info["end_frame"] + 1)
                if not self._is_frame_used(fid)
            ]
            if free_list:
                free_by_node[node_id] = free_list
        return free_by_node

    def allocate_blocks(
        self, num_pages: int, replication_factor: int = 2
    ) -> list[list[dict]]:
        """
        Reserva marcos primarios y de réplica en nodos distintos de forma balanceada.
        Retorna una lista por página con los descriptores de cada réplica asignada.
        """
        free_by_node = self._get_free_frames_by_node()
        if len(free_by_node) < replication_factor:
            raise RuntimeError(
                f"Nodos activos insuficientes ({len(free_by_node)}) para factor de replicación {replication_factor}."
            )

        total_free = sum(len(v) for v in free_by_node.values())
        if total_free < num_pages * replication_factor:
            raise RuntimeError("Espacio libre insuficiente en el clúster distribuido.")

        allocations: list[list[dict]] = []
        reserved_frames: list[int] = []

        try:
            for page_idx in range(num_pages):
                # Ordenar nodos con mayor espacio libre disponible para balanceo de carga
                candidate_nodes = sorted(
                    [nid for nid, flist in free_by_node.items() if flist],
                    key=lambda nid: len(free_by_node[nid]),
                    reverse=True,
                )
                if len(candidate_nodes) < replication_factor:
                    raise RuntimeError("No hay suficientes nodos distintos con espacio libre para replicar.")

                selected_nodes = candidate_nodes[:replication_factor]
                page_allocs = []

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
                            "frame_id": fid,
                            "node_id": nid,
                            "host": node_info["host"],
                            "port": node_info["port"],
                            "block_file": self.frames[fid]["block_file"],
                            "role": role,
                            "page_num": page_idx,
                        }
                    )
                allocations.append(page_allocs)
        except Exception:
            # Revertir reservas parciales en caso de error
            for fid in reserved_frames:
                self._set_frame_bit(fid, False)
                self.frames[fid]["status"] = "FREE"
                self.frames[fid]["page_num"] = None
                self.frames[fid]["role"] = None
            raise

        return allocations

    def commit_blocks(
        self,
        allocations: list[list[dict]],
        checksums: list[str] | dict[int, str],
        permissions: str = "rw-",
    ) -> list[list[int]]:
        """
        Confirma la escritura de bloques, guarda hashes SHA-256 y construye la tabla de páginas (PTEs).
        """
        perm_bits = permissions_to_bits(permissions)
        can_read = bool(perm_bits & BIT_L)
        can_write = bool(perm_bits & BIT_E)
        page_table: list[list[int]] = []

        for page_idx, page_replicas in enumerate(allocations):
            sha256_hash = (
                checksums[page_idx]
                if isinstance(checksums, (list, dict)) and page_idx < len(checksums)
                else None
            )
            page_ptes: list[int] = []
            for rep in page_replicas:
                fid = rep["frame_id"]
                self.frames[fid]["status"] = "OCCUPIED"
                self.frames[fid]["checksum"] = sha256_hash
                pte = pack_pte(
                    frame_num=fid,
                    valid=True,
                    modified=False,
                    referenced=False,
                    read=can_read,
                    write=can_write,
                )
                page_ptes.append(pte)
            page_table.append(page_ptes)

        return page_table

    def bind_inode(self, frame_ids: list[int], inode_id: int) -> None:
        """Asocia los marcos físicos confirmados al inode_id del archivo creado."""
        for fid in frame_ids:
            if fid in self.frames:
                self.frames[fid]["inode_id"] = inode_id

    def release_frames(self, frame_ids: list[int]) -> list[dict]:
        """
        Libera marcos en el bitmap y retorna la lista de bloques físicos a eliminar en los DataNodes.
        """
        targets_to_delete: list[dict] = []
        for fid in frame_ids:
            if fid not in self.frames:
                continue
            frame_info = self.frames[fid]
            nid = frame_info["node_id"]
            node_info = self.nodes.get(nid, {})

            targets_to_delete.append(
                {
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
            frame_info["page_num"] = None
            frame_info["role"] = None
            frame_info["checksum"] = None

        return targets_to_delete

    def get_frame_location(self, frame_id: int) -> dict | None:
        """Resuelve la ubicación física (DataNode y archivo .bin) de un marco."""
        frame = self.frames.get(frame_id)
        if not frame:
            return None
        node = self.nodes.get(frame["node_id"])
        if not node:
            return None
        return {
            "frame_id": frame_id,
            "node_id": node["node_id"],
            "host": node["host"],
            "port": node["port"],
            "alive": node["alive"],
            "block_file": frame["block_file"],
            "checksum": frame["checksum"],
            "role": frame["role"],
        }

    def get_summary(self) -> dict:
        """Retorna el estado global de marcos y capacidad por nodo (para `df` y `blocks`)."""
        used_frames = sum(1 for fid in range(self.total_frames) if self._is_frame_used(fid))
        free_frames = self.total_frames - used_frames

        nodes_summary = []
        for nid, node in self.nodes.items():
            start, end = node["start_frame"], node["end_frame"]
            node_used = sum(1 for fid in range(start, end + 1) if self._is_frame_used(fid))
            nodes_summary.append(
                {
                    "node_id": nid,
                    "host": node["host"],
                    "port": node["port"],
                    "alive": node["alive"],
                    "capacity_mb": node["capacity_mb"],
                    "used_mb": node_used,
                    "free_mb": node["capacity_mb"] - node_used,
                    "frame_range": [start, end],
                }
            )

        return {
            "total_frames": self.total_frames,
            "used_frames": used_frames,
            "free_frames": free_frames,
            "bitmap_hex": self.bitmap.hex(),
            "nodes": nodes_summary,
            "frames": list(self.frames.values()),
        }

    def to_dict(self) -> dict:
        """Serializa el estado completo para snapshots del WAL."""
        return {
            "nodes": self.nodes,
            "total_frames": self.total_frames,
            "bitmap_hex": self.bitmap.hex(),
            "frames": {str(k): v for k, v in self.frames.items()},
        }

    def load_from_dict(self, data: dict) -> None:
        """Restaura el estado desde un snapshot."""
        self.nodes = data.get("nodes", {})
        self.total_frames = data.get("total_frames", 0)
        self.bitmap = bytearray.fromhex(data.get("bitmap_hex", ""))
        self.frames = {int(k): v for k, v in data.get("frames", {}).items()}
