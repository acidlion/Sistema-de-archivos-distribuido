"""
coordinator/metadata/inodes.py
Tabla de I-nodos, Árbol de Directorios (Namespace), Permisos Globales (rwx)
y conexión directa con la MMU bit a bit (PTEs V/M/R/L/E).
"""
from __future__ import annotations

import time
from typing import Any, Optional

from common.mmu_bits import (
    BLOCK_SIZE,
    sync_pte_permissions,
    translate_virtual_address,
    unpack_pte,
    update_pte_bits,
)
from coordinator.metadata.block_table import BlockTable


class InodeManager:
    def __init__(self, block_table: BlockTable, config: Any = None) -> None:
        self.block_table = block_table
        self.block_size = (
            int(config.block_size)
            if config is not None and hasattr(config, "block_size")
            else int(config.get("block_size", BLOCK_SIZE))
            if isinstance(config, dict)
            else BLOCK_SIZE
        )
        self.next_inode_id: int = 1
        now = time.time()
        # El directorio raíz '/' tiene siempre inode_id = 0
        self.inodes: dict[int, dict[str, Any]] = {
            0: {
                "inode_id": 0,
                "type": "DIR",
                "name": "/",
                "parent_id": 0,
                "size_bytes": 0,
                "permissions": "rwx",
                "created_at": now,
                "modified_at": now,
                "children": {},  # nombre -> inode_id
                "page_table": [],
            }
        }

    # ------------------------------------------------------------------
    # UTILIDADES DE RUTAS Y PERMISOS
    # ------------------------------------------------------------------
    @staticmethod
    def _normalize_path(path: str) -> list[str]:
        clean = str(path or "").replace("\\", "/").strip()
        if not clean or clean == "/":
            return []
        return [part for part in clean.split("/") if part and part != "."]

    def get_full_path(self, inode_id: int) -> str:
        """Reconstruye la ruta POSIX absoluta de un i-nodo a partir de sus padres."""
        if inode_id == 0:
            return "/"
        parts: list[str] = []
        curr = self.inodes.get(inode_id)
        visited: set[int] = set()
        while curr is not None and curr["inode_id"] != 0 and curr["inode_id"] not in visited:
            visited.add(curr["inode_id"])
            parts.append(curr["name"])
            curr = self.inodes.get(curr["parent_id"])
        parts.reverse()
        return "/" + "/".join(parts)

    def _has_perm(self, inode: dict[str, Any], perm_char: str) -> bool:
        perms = inode.get("permissions", "---")
        idx = {"r": 0, "w": 1, "x": 2}[perm_char]
        return len(perms) > idx and perms[idx] == perm_char

    def _resolve_path(self, path: str, check_traverse: bool = True) -> Optional[dict[str, Any]]:
        parts = self._normalize_path(path)
        curr = self.inodes[0]
        for part in parts:
            if curr["type"] != "DIR":
                return None
            if check_traverse and not self._has_perm(curr, "x"):
                raise PermissionError(
                    f"Permiso de navegación (x) denegado en '{curr['name']}'."
                )
            child_id = curr["children"].get(part)
            if child_id is None:
                return None
            curr = self.inodes[child_id]
        return curr

    def _resolve_parent(self, path: str) -> tuple[dict[str, Any], str]:
        parts = self._normalize_path(path)
        if not parts:
            raise ValueError("Operación inválida sobre el directorio raíz '/'.")
        parent_parts = parts[:-1]
        target_name = parts[-1]
        parent = self._resolve_path("/" + "/".join(parent_parts), check_traverse=True)
        if parent is None:
            raise FileNotFoundError(f"Directorio padre no encontrado para '{path}'.")
        if parent["type"] != "DIR":
            raise NotADirectoryError(f"'{parent['name']}' no es un directorio.")
        return parent, target_name

    def get_inode(self, path: str) -> Optional[dict[str, Any]]:
        """Retorna el diccionario del i-nodo correspondiente a `path`, o None si no existe."""
        return self._resolve_path(path, check_traverse=False)

    # ------------------------------------------------------------------
    # OPERACIONES DE DIRECTORIO Y ARCHIVO
    # ------------------------------------------------------------------
    def mkdir(self, path: str, permissions: str = "rwx") -> dict[str, Any]:
        """Crea un nuevo directorio verificando permiso 'w' en el directorio padre."""
        parent, dir_name = self._resolve_parent(path)
        if not self._has_perm(parent, "w"):
            raise PermissionError(f"Permiso de escritura (w) denegado en '{parent['name']}'.")
        if dir_name in parent["children"]:
            raise FileExistsError(f"Ya existe '{dir_name}' en '{parent['name']}'.")

        now = time.time()
        inode_id = self.next_inode_id
        self.next_inode_id += 1

        new_dir = {
            "inode_id": inode_id,
            "type": "DIR",
            "name": dir_name,
            "parent_id": parent["inode_id"],
            "size_bytes": 0,
            "permissions": permissions,
            "created_at": now,
            "modified_at": now,
            "children": {},
            "page_table": [],
        }
        self.inodes[inode_id] = new_dir
        parent["children"][dir_name] = inode_id
        parent["modified_at"] = now
        return new_dir

    def create_file(
        self,
        path: str,
        size_bytes: int,
        page_table: list[list[int]],
        permissions: str = "rw-",
    ) -> dict[str, Any]:
        """Crea el i-nodo de un archivo tras un COMMIT_WRITE exitoso."""
        parent, file_name = self._resolve_parent(path)
        if not self._has_perm(parent, "w"):
            raise PermissionError(f"Permiso de escritura (w) denegado en '{parent['name']}'.")

        if file_name in parent["children"]:
            old_id = parent["children"][file_name]
            old_inode = self.inodes[old_id]
            if old_inode["type"] == "DIR":
                raise IsADirectoryError(f"No se puede sobrescribir el directorio '{file_name}'.")
            self.remove(path)

        synced_pt = [
            [sync_pte_permissions(pte, permissions) for pte in page_ptes]
            for page_ptes in page_table
        ]

        now = time.time()
        inode_id = self.next_inode_id
        self.next_inode_id += 1

        new_file = {
            "inode_id": inode_id,
            "type": "FILE",
            "name": file_name,
            "parent_id": parent["inode_id"],
            "size_bytes": int(size_bytes),
            "permissions": permissions,
            "created_at": now,
            "modified_at": now,
            "children": {},
            "page_table": synced_pt,
        }
        self.inodes[inode_id] = new_file
        parent["children"][file_name] = inode_id
        parent["modified_at"] = now
        return new_file

    def build_read_plan(self, path: str) -> dict[str, Any]:
        """
        Genera el plan de lectura en el formato exacto esperado por client/api.py:
          inode: {inode_id, size_bytes, perms, permissions}
          pages: [{page, sha256, size, locations: [{frame, node_id, host, port, valid}]}]
        Valida permiso de lectura (r / bit L=1) y actualiza bit R=1 (Referenciada).
        """
        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Archivo no encontrado: '{path}'.")
        if inode["type"] != "FILE":
            raise IsADirectoryError(f"'{path}' es un directorio, no un archivo.")
        if not self._has_perm(inode, "r"):
            raise PermissionError(f"Permiso de lectura (r) denegado para '{path}'.")

        total_size = int(inode["size_bytes"])
        pages_out: list[dict[str, Any]] = []

        for page_idx, page_ptes in enumerate(inode["page_table"]):
            if page_ptes and not unpack_pte(page_ptes[0])["L"]:
                raise PermissionError(
                    f"Permiso denegado en PTE (bit L=0) para página {page_idx}."
                )

            expected_page_size = min(
                self.block_size, max(0, total_size - page_idx * self.block_size)
            )
            locations: list[dict[str, Any]] = []
            page_sha: Optional[str] = None
            updated_row: list[int] = []

            for pte in page_ptes:
                info = unpack_pte(pte)
                loc = self.block_table.get_frame_location(info["frame_num"])
                if not loc:
                    updated_row.append(pte)
                    continue

                is_healthy = bool(info["V"] and loc["alive"])
                if is_healthy:
                    updated_row.append(update_pte_bits(pte, referenced=True))
                else:
                    updated_row.append(pte)

                if page_sha is None and loc.get("checksum"):
                    page_sha = loc["checksum"]

                locations.append(
                    {
                        "frame": info["frame_num"],
                        "node_id": loc["node_id"],
                        "host": loc["host"],
                        "port": int(loc["port"]),
                        "valid": is_healthy,
                        "block_file": loc["block_file"],
                        "role": loc["role"],
                        "pte_hex": info["pte_hex"],
                    }
                )

            inode["page_table"][page_idx] = updated_row
            locations.sort(key=lambda r: 0 if r["valid"] else 1)

            pages_out.append(
                {
                    "page": page_idx,
                    "sha256": page_sha,
                    "size": expected_page_size,
                    "locations": locations,
                }
            )

        return {
            "inode": {
                "inode_id": inode["inode_id"],
                "size_bytes": total_size,
                "perms": inode["permissions"],
                "permissions": inode["permissions"],
            },
            "pages": pages_out,
        }

    def list_dir(self, path: str = "/", detailed: bool = False) -> list[dict[str, Any]]:
        """
        Implementa `ls` y `ls -l` validando permiso 'r'.
        Incluye los campos esperados por client/cli.py y client/gui.py.
        """
        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Ruta no encontrada: '{path}'.")
        if not self._has_perm(inode, "r"):
            raise PermissionError(f"Permiso de lectura (r) denegado para listar '{path}'.")

        targets = (
            [inode]
            if inode["type"] == "FILE"
            else [self.inodes[cid] for cid in sorted(inode["children"].values())]
        )

        result: list[dict[str, Any]] = []
        for item in targets:
            entry = {
                "name": item["name"],
                "type": item["type"],
                "inode_id": item["inode_id"],
                "perms": item["permissions"],
                "permissions": item["permissions"],
                "size": int(item["size_bytes"]),
                "size_bytes": int(item["size_bytes"]),
                "blocks": len(item["page_table"]),
                "modified_at": item["modified_at"],
            }
            result.append(entry)
        return result

    def remove(self, path: str) -> list[int]:
        """
        Elimina un archivo o directorio vacío.
        Retorna la lista de frame_ids ocupados para que server.py invoque release_frames().
        """
        if str(path or "").strip() == "/":
            raise PermissionError("No se puede eliminar el directorio raíz '/'.")

        parent, name = self._resolve_parent(path)
        if not self._has_perm(parent, "w"):
            raise PermissionError(f"Permiso de escritura (w) denegado en '{parent['name']}'.")

        target_id = parent["children"].get(name)
        if target_id is None:
            raise FileNotFoundError(f"No existe '{path}'.")

        target = self.inodes[target_id]
        if target["type"] == "FILE" and not self._has_perm(target, "w"):
            raise PermissionError(
                "Archivo protegido contra eliminación (permiso 'w' / bit E=0)."
            )

        if target["type"] == "DIR" and target["children"]:
            raise OSError(f"El directorio '{path}' no está vacío.")

        frames_to_free: list[int] = []
        if target["type"] == "FILE":
            for page_ptes in target["page_table"]:
                for pte in page_ptes:
                    frames_to_free.append(unpack_pte(pte)["frame_num"])

        del parent["children"][name]
        del self.inodes[target_id]
        parent["modified_at"] = time.time()
        return frames_to_free

    def chmod(self, path: str, permissions: str) -> dict[str, Any]:
        """Modifica permisos globales (rwx) y sincroniza bits L y E en todas las PTEs."""
        if len(permissions) != 3 or any(
            c not in valid for c, valid in zip(permissions, ("r-", "w-", "x-"))
        ):
            raise ValueError(
                f"Formato de permisos inválido: '{permissions}'. Use formato 'rwx'."
            )

        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Ruta no encontrada: '{path}'.")

        inode["permissions"] = permissions
        inode["modified_at"] = time.time()

        if inode["type"] == "FILE":
            inode["page_table"] = [
                [sync_pte_permissions(pte, permissions) for pte in page_ptes]
                for page_ptes in inode["page_table"]
            ]

        return {
            "inode_id": inode["inode_id"],
            "name": inode["name"],
            "type": inode["type"],
            "perms": inode["permissions"],
            "permissions": inode["permissions"],
            "page_table_hex": [[hex(p) for p in row] for row in inode["page_table"]],
        }

    # ------------------------------------------------------------------
    # TOLERANCIA A FALLOS: BITS V DE PTE Y RE-REPLICACIÓN
    # ------------------------------------------------------------------
    def mark_node_frames_validity(self, node_id: str, valid: bool) -> int:
        """
        Actualiza el bit V (Válida) en todas las PTEs cuyos marcos pertenecen a `node_id`.
        Retorna el número de PTEs actualizadas.
        """
        updated_count = 0
        for inode in self.inodes.values():
            if inode["type"] != "FILE":
                continue
            new_table: list[list[int]] = []
            for page_ptes in inode["page_table"]:
                new_row: list[int] = []
                for pte in page_ptes:
                    info = unpack_pte(pte)
                    owner = self.block_table.get_node_of_frame(info["frame_num"])
                    if owner == node_id:
                        new_row.append(update_pte_bits(pte, valid=valid))
                        updated_count += 1
                    else:
                        new_row.append(pte)
                new_table.append(new_row)
            inode["page_table"] = new_table
        return updated_count

    def get_under_replicated_pages(
        self, replication_factor: int
    ) -> list[dict[str, Any]]:
        """
        Identifica páginas de archivos que tienen menos de `replication_factor`
        réplicas válidas (V=1 en nodos activos) pero aún conservan al menos 1 copia sana.
        """
        tasks: list[dict[str, Any]] = []
        for inode_id, inode in self.inodes.items():
            if inode["type"] != "FILE" or not inode["page_table"]:
                continue
            full_path = self.get_full_path(inode_id)
            for page_idx, page_ptes in enumerate(inode["page_table"]):
                healthy: list[dict[str, Any]] = []
                dead: list[int] = []
                healthy_nodes: set[str] = set()

                for pte in page_ptes:
                    info = unpack_pte(pte)
                    loc = self.block_table.get_frame_location(info["frame_num"])
                    if loc and info["V"] and loc["alive"]:
                        healthy.append(loc)
                        healthy_nodes.add(loc["node_id"])
                    else:
                        dead.append(info["frame_num"])

                if 0 < len(healthy) < replication_factor:
                    tasks.append(
                        {
                            "inode_id": inode_id,
                            "path": full_path,
                            "page_num": page_idx,
                            "permissions": inode["permissions"],
                            "missing_count": replication_factor - len(healthy),
                            "healthy_replicas": healthy,
                            "dead_frames": dead,
                            "healthy_nodes": healthy_nodes,
                        }
                    )
        return tasks

    def add_replica_pte(
        self,
        inode_id: int,
        page_num: int,
        new_pte: int,
        replace_dead_frame: Optional[int] = None,
    ) -> bool:
        """Inserta una PTE nueva tras re-replicar y opcionalmente reemplaza una PTE caída."""
        inode = self.inodes.get(inode_id)
        if inode is None or inode["type"] != "FILE":
            return False
        if not (0 <= page_num < len(inode["page_table"])):
            return False

        row = list(inode["page_table"][page_num])
        if replace_dead_frame is not None:
            row = [p for p in row if unpack_pte(p)["frame_num"] != replace_dead_frame]
        row.append(new_pte)
        inode["page_table"][page_num] = row
        inode["modified_at"] = time.time()
        return True

    # ------------------------------------------------------------------
    # INSPECCIÓN `stat` Y FORMATO BIN/DEC/HEX PARA CLI Y GUI
    # ------------------------------------------------------------------
    def stat(self, path: str, virtual_offset: Optional[int] = None) -> dict[str, Any]:
        """
        Retorna metadatos detallados del i-nodo, tabla de páginas completa y, si se provee
        `virtual_offset`, la traducción completa BIN/DEC/HEX en dos saltos.
        """
        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Ruta no encontrada: '{path}'.")

        decoded_table: list[dict[str, Any]] = []
        for p_idx, page_ptes in enumerate(inode["page_table"]):
            entries: list[dict[str, Any]] = []
            for pte in page_ptes:
                info = unpack_pte(pte)
                loc = self.block_table.get_frame_location(info["frame_num"])
                entries.append(
                    {
                        "pte_hex": info["pte_hex"],
                        "frame_num": info["frame_num"],
                        "node_id": loc["node_id"] if loc else None,
                        "host": loc["host"] if loc else None,
                        "port": loc["port"] if loc else None,
                        "alive": loc["alive"] if loc else False,
                        "role": loc["role"] if loc else None,
                        "bits": (
                            f"V={int(info['V'])} M={int(info['M'])} R={int(info['R'])} "
                            f"L={int(info['L'])} E={int(info['E'])}"
                        ),
                    }
                )
            decoded_table.append({"page_num": p_idx, "entries": entries})

        response: dict[str, Any] = {
            "inode_id": inode["inode_id"],
            "name": inode["name"],
            "path": self.get_full_path(inode["inode_id"]),
            "type": inode["type"],
            "parent_id": inode["parent_id"],
            "size_bytes": int(inode["size_bytes"]),
            "perms": inode["permissions"],
            "permissions": inode["permissions"],
            "blocks": len(inode["page_table"]),
            "created_at": inode["created_at"],
            "modified_at": inode["modified_at"],
            "page_table": decoded_table,
            "translation": None,
        }

        if virtual_offset is not None:
            if inode["type"] != "FILE":
                raise ValueError("La traducción de direcciones solo aplica a archivos.")
            if not inode["page_table"] or inode["size_bytes"] == 0:
                raise ValueError("El archivo está vacío (0 bytes); no tiene páginas asignadas.")
            if virtual_offset < 0 or virtual_offset >= inode["size_bytes"]:
                raise ValueError(
                    f"Offset virtual {virtual_offset} fuera de rango "
                    f"(0 .. {inode['size_bytes'] - 1})."
                )
            trans = translate_virtual_address(
                virtual_offset=virtual_offset,
                page_table=inode["page_table"],
                operation="read",
                block_size=self.block_size,
            )
            loc = self.block_table.get_frame_location(trans["frame_num"])
            trans["datanode"] = loc
            response["translation"] = trans

        return response

    @staticmethod
    def format_stat_output(info: dict[str, Any]) -> str:
        """Renderiza la salida legible de `stat` (con BIN/DEC/HEX) para CLI e Inspector GUI."""
        lines = [
            f"Archivo/Dir : {info['path']} ({info['type']})",
            f"Inode ID    : {info['inode_id']}   Permisos: {info['permissions']}   "
            f"Tamaño: {info['size_bytes']} bytes ({info['blocks']} bloques)",
        ]

        pt = info.get("page_table") or []
        if pt:
            lines.append("")
            lines.append("Tabla de Páginas (PTEs por página lógica):")
            lines.append(
                f"  {'Pág':>4} | {'PTE (hex)':>10} | {'Marco':>6} | {'Nodo':<10} | "
                f"{'Rol':<8} | Bits (V M R L E)"
            )
            lines.append("  " + "-" * 70)
            for row in pt:
                for ent in row["entries"]:
                    node_lbl = str(ent.get("node_id") or "?")
                    if not ent.get("alive", True):
                        node_lbl += " [CAÍDO]"
                    lines.append(
                        f"  {row['page_num']:>4} | {ent['pte_hex']:>10} | "
                        f"{ent['frame_num']:>6} | {node_lbl:<10} | "
                        f"{str(ent.get('role') or '-'):<8} | {ent['bits']}"
                    )

        tr = info.get("translation")
        if tr:
            fmt = tr["formatted"]
            cb = fmt["control_bits"]
            dn = tr.get("datanode") or {}
            lines.append("")
            lines.append("Traducción de Dirección Virtual -> Física (2 saltos):")
            lines.append(
                f"  Dir. Virtual : DEC={fmt['virtual_address']['dec']}  "
                f"HEX={fmt['virtual_address']['hex']}  "
                f"BIN={fmt['virtual_address']['bin']}"
            )
            lines.append(
                f"  Dir. Física  : DEC={fmt['physical_address']['dec']}  "
                f"HEX={fmt['physical_address']['hex']}  "
                f"BIN={fmt['physical_address']['bin']}"
            )
            lines.append(
                f"  Página Lóg.  : {fmt['page_num']['dec']} ({fmt['page_num']['hex']})"
                f"   Marco Físico: {fmt['frame_num']['dec']} ({fmt['frame_num']['hex']})"
            )
            lines.append(
                f"  Offset (20b) : DEC={fmt['offset']['dec']}  "
                f"HEX={fmt['offset']['hex']}  BIN={fmt['offset']['bin']}"
            )
            lines.append(
                f"  Bits Control : V={cb['V']} M={cb['M']} R={cb['R']} L={cb['L']} E={cb['E']} "
                f"(BIN={cb['bin']} HEX={cb['hex']})"
            )
            lines.append(
                f"  Ubicación    : Nodo {dn.get('node_id', '?')} "
                f"({dn.get('host', '?')}:{dn.get('port', '?')}) -> "
                f"espacioCompartido/{tr['local_filename']}"
            )
            if tr.get("failover_used"):
                lines.append(
                    "  [!] Failover activado: PTE primaria con V=0; resuelto mediante réplica sana."
                )

        return "\n".join(lines)

    # ------------------------------------------------------------------
    # SERIALIZACIÓN PARA SNAPSHOTS
    # ------------------------------------------------------------------
    def to_dict(self) -> dict[str, Any]:
        """Serializa el árbol de i-nodos para snapshots del WAL."""
        return {
            "next_inode_id": self.next_inode_id,
            "inodes": {str(k): v for k, v in self.inodes.items()},
        }

    def load_from_dict(self, data: dict[str, Any]) -> None:
        """Restaura el árbol de i-nodos desde un snapshot."""
        self.next_inode_id = int(data.get("next_inode_id", 1))
        self.inodes = {int(k): v for k, v in data.get("inodes", {}).items()}