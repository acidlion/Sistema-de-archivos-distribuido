from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any


DEFAULT_BLOCK_SIZE_BYTES = 1024 * 1024  # 1 MB


class QuotaExceededError(Exception):
    """Se lanza cuando un bloque supera la cuota disponible del nodo."""


class BlockNotFoundError(FileNotFoundError):
    """Se lanza cuando el bloque solicitado no existe en el almacenamiento."""


class BlockCorruptedError(ValueError):
    """Se lanza cuando el hash SHA-256 del bloque no coincide."""


class BlockStorage:
    """Gestiona bloques de hasta 1 MB, cuota (espacioCompartido) e integridad SHA-256."""

    def __init__(
        self,
        base_dir: str | Path = "./data_blocks",
        quota_mb: float = 64.0,
        block_size_bytes: int = DEFAULT_BLOCK_SIZE_BYTES,
    ) -> None:
        if quota_mb <= 0:
            raise ValueError("quota_mb debe ser mayor que 0.")
        if block_size_bytes <= 0:
            raise ValueError("block_size_bytes debe ser mayor que 0.")

        self.base_dir = Path(base_dir)
        self.blocks_dir = self.base_dir / "blocks"
        self.meta_path = self.base_dir / "storage_meta.json"
        self.quota_bytes = int(quota_mb * 1024 * 1024)
        self.block_size_bytes = int(block_size_bytes)

        self.blocks_dir.mkdir(parents=True, exist_ok=True)
        self._index: dict[str, dict[str, Any]] = {}
        self._load_or_rebuild_index()

    @staticmethod
    def compute_sha256(data: bytes) -> str:
        """Calcula el digest hexadecimal SHA-256 de un arreglo de bytes."""
        return hashlib.sha256(data).hexdigest()

    def _block_path(self, block_id: str) -> Path:
        safe_name = block_id.replace("/", "_").replace("\\", "_")
        return self.blocks_dir / f"{safe_name}.bin"

    def _load_or_rebuild_index(self) -> None:
        """Carga el índice de bloques o lo reconstruye desde los archivos en disco."""
        if self.meta_path.exists():
            try:
                raw = json.loads(self.meta_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict):
                    rebuilt: dict[str, dict[str, Any]] = {}
                    for block_id, info in raw.items():
                        path = self._block_path(block_id)
                        if path.exists():
                            size = path.stat().st_size
                            sha = info.get("sha256") or self.compute_sha256(path.read_bytes())
                            rebuilt[block_id] = {
                                "size_bytes": size,
                                "sha256": sha,
                            }
                    self._index = rebuilt
                    self._save_index()
                    return
            except (json.JSONDecodeError, OSError):
                pass

        rebuilt_from_disk: dict[str, dict[str, Any]] = {}
        for file_path in self.blocks_dir.glob("*.bin"):
            block_id = file_path.stem
            data = file_path.read_bytes()
            rebuilt_from_disk[block_id] = {
                "size_bytes": len(data),
                "sha256": self.compute_sha256(data),
            }
        self._index = rebuilt_from_disk
        self._save_index()

    def _save_index(self) -> None:
        """Guarda el índice de bloques de forma atómica."""
        self.base_dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=str(self.base_dir), prefix=".meta_", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(self._index, f, indent=2)
            os.replace(tmp_name, self.meta_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.remove(tmp_name)
            raise

    def used_bytes(self) -> int:
        """Devuelve el total de bytes actualmente ocupados por los bloques."""
        return sum(int(item["size_bytes"]) for item in self._index.values())

    def free_bytes(self) -> int:
        """Devuelve los bytes disponibles dentro de la cuota."""
        return max(0, self.quota_bytes - self.used_bytes())

    def used_mb(self) -> float:
        """Devuelve el espacio usado en megabytes (MB)."""
        return round(self.used_bytes() / (1024 * 1024), 4)

    def free_mb(self) -> float:
        """Devuelve el espacio libre en megabytes (MB)."""
        return round(self.free_bytes() / (1024 * 1024), 4)

    def quota_mb(self) -> float:
        """Devuelve la cuota configurada en megabytes (MB)."""
        return round(self.quota_bytes / (1024 * 1024), 4)

    def list_blocks(self) -> list[str]:
        """Devuelve la lista de IDs de bloques almacenados."""
        return list(self._index.keys())

    def get_block_checksum(self, block_id: str) -> str:
        """Devuelve el SHA-256 registrado de un bloque."""
        if block_id not in self._index:
            raise BlockNotFoundError(f"Bloque no encontrado: {block_id}")
        return str(self._index[block_id]["sha256"])

    def write_block(self, block_id: str, data: bytes, expected_sha256: str | None = None) -> dict[str, Any]:
        """Guarda un bloque (hasta 1 MB) validando cuota y SHA-256."""
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError("data debe ser de tipo bytes.")
        payload = bytes(data)

        if len(payload) > self.block_size_bytes:
            raise ValueError(
                f"El tamaño del bloque ({len(payload)} bytes) excede el máximo de {self.block_size_bytes} bytes."
            )

        digest = self.compute_sha256(payload)
        if expected_sha256 is not None and digest != expected_sha256:
            raise BlockCorruptedError(
                f"SHA-256 no coincide al escribir {block_id}: esperado {expected_sha256}, obtenido {digest}."
            )

        existing_size = int(self._index[block_id]["size_bytes"]) if block_id in self._index else 0
        projected_used = self.used_bytes() - existing_size + len(payload)
        if projected_used > self.quota_bytes:
            raise QuotaExceededError(
                f"Cuota insuficiente para {block_id}: se requieren {len(payload)} bytes y hay {self.free_bytes()} libres."
            )

        target_path = self._block_path(block_id)
        fd, tmp_name = tempfile.mkstemp(dir=str(self.blocks_dir), prefix=".blk_", suffix=".tmp")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(payload)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, target_path)
        except Exception:
            if os.path.exists(tmp_name):
                os.remove(tmp_name)
            raise

        self._index[block_id] = {
            "size_bytes": len(payload),
            "sha256": digest,
        }
        self._save_index()

        return {
            "block_id": block_id,
            "size_bytes": len(payload),
            "sha256": digest,
            "used_mb": self.used_mb(),
            "free_mb": self.free_mb(),
        }

    def read_block(self, block_id: str, verify_integrity: bool = True) -> bytes:
        """Lee un bloque del disco y verifica su SHA-256 si verify_integrity=True."""
        if block_id not in self._index:
            raise BlockNotFoundError(f"Bloque no encontrado: {block_id}")

        path = self._block_path(block_id)
        if not path.exists():
            del self._index[block_id]
            self._save_index()
            raise BlockNotFoundError(f"Archivo de bloque ausente en disco: {block_id}")

        data = path.read_bytes()
        if verify_integrity:
            expected = str(self._index[block_id]["sha256"])
            actual = self.compute_sha256(data)
            if actual != expected:
                raise BlockCorruptedError(
                    f"Integridad comprometida en {block_id}: esperado {expected}, obtenido {actual}."
                )
        return data

    def verify_block(self, block_id: str) -> bool:
        """Verifica si un bloque existe y su SHA-256 coincide."""
        try:
            self.read_block(block_id, verify_integrity=True)
            return True
        except (BlockNotFoundError, BlockCorruptedError):
            return False

    def delete_block(self, block_id: str) -> bool:
        """Elimina un bloque y libera espacio de la cuota."""
        if block_id not in self._index:
            return False

        path = self._block_path(block_id)
        if path.exists():
            path.unlink()

        del self._index[block_id]
        self._save_index()
        return True

    def stats(self) -> dict[str, Any]:
        """Devuelve un resumen de cuota y bloques almacenados."""
        return {
            "base_dir": str(self.base_dir),
            "quota_mb": self.quota_mb(),
            "used_mb": self.used_mb(),
            "free_mb": self.free_mb(),
            "used_bytes": self.used_bytes(),
            "quota_bytes": self.quota_bytes,
            "active_blocks": len(self._index),
            "blocks": self.list_blocks(),
        }