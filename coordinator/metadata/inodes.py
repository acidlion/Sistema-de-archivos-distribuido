"""
Tabla de I-nodos, Árbol de Directorios (Namespace) y Permisos Globales (rwx).
Implementa los contratos exactos invocados por coordinator/server.py.
"""

import time
from common.mmu_bits import (
    BLOCK_SIZE,
    sync_pte_permissions,
    translate_virtual_address,
    unpack_pte,
)
from coordinator.metadata.block_table import BlockTable


class InodeManager:
    def __init__(self, block_table: BlockTable):
        self.block_table = block_table
        self.next_inode_id: int = 1
        now = time.time()
        # El directorio raíz '/' tiene siempre inode_id = 0
        self.inodes: dict[int, dict] = {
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

    @staticmethod
    def _normalize_path(path: str) -> list[str]:
        clean = path.strip()
        if not clean or clean == "/":
            return []
        return [part for part in clean.split("/") if part and part != "."]

    def _has_perm(self, inode: dict, perm_char: str) -> bool:
        perms = inode.get("permissions", "---")
        idx = {"r": 0, "w": 1, "x": 2}[perm_char]
        return len(perms) > idx and perms[idx] == perm_char

    def _resolve_path(self, path: str, check_traverse: bool = True) -> dict | None:
        parts = self._normalize_path(path)
        curr = self.inodes[0]
        for part in parts:
            if curr["type"] != "DIR":
                return None
            if check_traverse and not self._has_perm(curr, "x"):
                raise PermissionError(f"Permiso de ejecución/navegación (x) denegado en '{curr['name']}'.")
            child_id = curr["children"].get(part)
            if child_id is None:
                return None
            curr = self.inodes[child_id]
        return curr

    def _resolve_parent(self, path: str) -> tuple[dict, str]:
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

    def get_inode(self, path: str) -> dict | None:
        """Retorna el diccionario del i-nodo correspondiente a `path`, o None si no existe."""
        return self._resolve_path(path, check_traverse=False)

    def mkdir(self, path: str, permissions: str = "rwx") -> dict:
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
    ) -> dict:
        """Crea el i-nodo de un archivo tras un COMMIT_WRITE exitoso."""
        parent, file_name = self._resolve_parent(path)
        if not self._has_perm(parent, "w"):
            raise PermissionError(f"Permiso de escritura (w) denegado en '{parent['name']}'.")

        # Si el archivo ya existía, se libera su espacio previo
        if file_name in parent["children"]:
            old_id = parent["children"][file_name]
            old_inode = self.inodes[old_id]
            if old_inode["type"] == "DIR":
                raise IsADirectoryError(f"No se puede sobrescribir el directorio '{file_name}'.")
            self.remove(path)

        # Sincronizar bits L/E en las PTEs según permisos globales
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
            "size_bytes": size_bytes,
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

    def build_read_plan(self, path: str) -> list[dict]:
        """
        Genera el plan ordenado de lectura página por página con ubicaciones primaria/réplica.
        Valida permisos de lectura (r / bit L=1) y ejecuta failover si V=0.
        """
        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Archivo no encontrado: '{path}'.")
        if inode["type"] != "FILE":
            raise IsADirectoryError(f"'{path}' es un directorio, no un archivo.")
        if not self._has_perm(inode, "r"):
            raise PermissionError(f"Permiso de lectura (r) denegado para '{path}'.")

        read_plan: list[dict] = []
        for page_idx, page_ptes in enumerate(inode["page_table"]):
            # Verificar bit L en la PTE primaria
            if page_ptes and not unpack_pte(page_ptes[0])["L"]:
                raise PermissionError(f"Permiso denegado en PTE (bit L=0) para página {page_idx}.")

            replicas_plan = []
            valid_found = False
            for pte in page_ptes:
                info = unpack_pte(pte)
                loc = self.block_table.get_frame_location(info["frame_num"])
                if not loc:
                    continue
                is_healthy = info["V"] and loc["alive"]
                if is_healthy:
                    valid_found = True
                replicas_plan.append(
                    {
                        "frame_id": info["frame_num"],
                        "node_id": loc["node_id"],
                        "host": loc["host"],
                        "port": loc["port"],
                        "block_file": loc["block_file"],
                        "checksum": loc["checksum"],
                        "role": loc["role"],
                        "valid": is_healthy,
                        "pte_hex": info["pte_hex"],
                    }
                )

            if not valid_found:
                raise RuntimeError(f"Page Fault crítico: página {page_idx} sin réplicas disponibles.")

            # Ordenar poniendo primero las réplicas válidas (V=1)
            replicas_plan.sort(key=lambda r: not r["valid"])
            read_plan.append(
                {
                    "page_num": page_idx,
                    "replicas": replicas_plan,
                }
            )

        return read_plan

    def list_dir(self, path: str = "/", detailed: bool = False) -> list[dict]:
        """Implementa `ls` y `ls -l` validando permiso 'r' sobre el directorio."""
        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Ruta no encontrada: '{path}'.")
        if not self._has_perm(inode, "r"):
            raise PermissionError(f"Permiso de lectura (r) denegado para listar '{path}'.")

        targets = [inode] if inode["type"] == "FILE" else [
            self.inodes[cid] for cid in sorted(inode["children"].values())
        ]

        result = []
        for item in targets:
            entry = {
                "name": item["name"],
                "type": item["type"],
            }
            if detailed:
                entry.update(
                    {
                        "inode_id": item["inode_id"],
                        "permissions": item["permissions"],
                        "size_bytes": item["size_bytes"],
                        "blocks": len(item["page_table"]),
                        "modified_at": item["modified_at"],
                    }
                )
            result.append(entry)
        return result

    def remove(self, path: str) -> list[int]:
        """
        Elimina un archivo o directorio vacío.
        Retorna la lista de frame_ids ocupados para que server.py invoque release_frames().
        """
        if path.strip() == "/":
            raise PermissionError("No se puede eliminar el directorio raíz '/'.")

        parent, name = self._resolve_parent(path)
        if not self._has_perm(parent, "w"):
            raise PermissionError(f"Permiso de escritura (w) denegado en '{parent['name']}'.")

        target_id = parent["children"].get(name)
        if target_id is None:
            raise FileNotFoundError(f"No existe '{path}'.")

        target = self.inodes[target_id]
        if target["type"] == "FILE" and not self._has_perm(target, "w"):
            raise PermissionError(f"Archivo protegido contra eliminación (permiso 'w' / bit E=0).")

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

    def chmod(self, path: str, permissions: str) -> dict:
        """
        Modifica permisos globales (rwx) y sincroniza bits L y E en todas las PTEs del archivo.
        """
        if len(permissions) != 3 or any(
            c not in valid for c, valid in zip(permissions, ("r-", "w-", "x-"))
        ):
            raise ValueError(f"Formato de permisos inválido: '{permissions}'. Use formato 'rwx'.")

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
            "permissions": inode["permissions"],
            "page_table_hex": [[hex(p) for p in row] for row in inode["page_table"]],
        }

    def stat(self, path: str, virtual_offset: int | None = None) -> dict:
        """
        Retorna metadatos detallados del i-nodo, tabla de páginas completa y, si se provee
        `virtual_offset`, la traducción completa BIN/DEC/HEX en dos saltos.
        """
        inode = self._resolve_path(path, check_traverse=True)
        if inode is None:
            raise FileNotFoundError(f"Ruta no encontrada: '{path}'.")

        decoded_table = []
        for p_idx, page_ptes in enumerate(inode["page_table"]):
            entries = []
            for pte in page_ptes:
                info = unpack_pte(pte)
                loc = self.block_table.get_frame_location(info["frame_num"])
                entries.append(
                    {
                        "pte_hex": info["pte_hex"],
                        "frame_num": info["frame_num"],
                        "node_id": loc["node_id"] if loc else None,
                        "role": loc["role"] if loc else None,
                        "bits": f"V={int(info['V'])} M={int(info['M'])} R={int(info['R'])} L={int(info['L'])} E={int(info['E'])}",
                    }
                )
            decoded_table.append({"page_num": p_idx, "entries": entries})

        response = {
            "inode_id": inode["inode_id"],
            "name": inode["name"],
            "type": inode["type"],
            "parent_id": inode["parent_id"],
            "size_bytes": inode["size_bytes"],
            "permissions": inode["permissions"],
            "blocks": len(inode["page_table"]),
            "created_at": inode["created_at"],
            "modified_at": inode["modified_at"],
            "page_table": decoded_table,
            "translation": None,
        }

        if virtual_offset is not None and inode["type"] == "FILE" and inode["page_table"]:
            if virtual_offset >= inode["size_bytes"]:
                raise ValueError(
                    f"Offset virtual {virtual_offset} excede el tamaño del archivo ({inode['size_bytes']} bytes)."
                )
            trans = translate_virtual_address(
                virtual_offset=virtual_offset,
                page_table=inode["page_table"],
                operation="read",
                block_size=BLOCK_SIZE,
            )
            loc = self.block_table.get_frame_location(trans["frame_num"])
            trans["datanode"] = loc
            response["translation"] = trans

        return response

    def to_dict(self) -> dict:
        """Serializa el árbol de i-nodos para snapshots del WAL."""
        return {
            "next_inode_id": self.next_inode_id,
            "inodes": {str(k): v for k, v in self.inodes.items()},
        }

    def load_from_dict(self, data: dict) -> None:
        """Restaura el árbol de i-nodos desde un snapshot."""
        self.next_inode_id = data.get("next_inode_id", 1)
        self.inodes = {int(k): v for k, v in data.get("inodes", {}).items()}
