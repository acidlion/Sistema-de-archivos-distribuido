"""
datanode/storage.py
Gestiona el almacenamiento local de bloques de hasta 1 MB dentro de espacioCompartido,
aplicando cuota estricta, integridad SHA-256, escritura atómica y seguridad multihilo.
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any


DEFAULT_BLOCK_SIZE_BYTES = 1024 * 1024  # 1 MB


class QuotaExceededError(Exception):
    """Se lanza cuando un bloque supera la cuota disponible del nodo."""


class BlockNotFoundError(FileNotFoundError):
    """Se lanza cuando el bloque solicitado no existe en el almacenamiento."""


class BlockCorruptedError(ValueError):
    """Se lanza cuando el hash SHA-256 del bloque no coincide."""


def normalize_block_id(block_id: str | int) -> str:
    """
    Normaliza cualquier identificador de bloque a su nombre base sin '.bin':
      42              -> 'blk_00042'
      'blk_00042.bin' -> 'blk_00042'
      'blk_00042'     -> 'blk_00042'
    """
    if isinstance(block_id, int) and not isinstance(block_id, bool):
        if block_id < 0:
            raise ValueError("El número de marco no puede ser negativo.")
        return f"blk_{block_id:05d}"

    raw = str(block_id).strip()
    if not raw:
        raise ValueError("block_id no puede estar vacío.")
    if raw.isdigit():
        return f"blk_{int(raw):05d}"

    safe = raw.replace("/", "_").replace("\\", "_")
    if safe.lower().endswith(".bin"):
        safe = safe[:-4]
    if not safe:
        raise ValueError(f"block_id inválido: {block_id!r}")
    return safe


class BlockStorage:
    """Gestiona bloques de hasta 1 MB, cuota (espacioCompartido) e integridad SHA-256."""

    def __init__(
        self,
        base_dir: str | Path = "espacioCompartido",
        quota_mb: float = 70.0,
        block_size_bytes: int = DEFAULT_BLOCK_SIZE_BYTES,
    ) -> None:
        if quota_mb <= 0:
            raise ValueError("quota_mb debe ser mayor que 0.")
        if block_size_bytes <= 0:
            raise ValueError("block_size_bytes debe ser mayor que 0.")

        self.base_dir = Path(base_dir)
        self.blocks_dir = self.base_dir
        self.meta_path = self.base_dir / "storage_meta.json"
        self.quota_bytes = int(quota_mb * 1024 * 1024)
        self.block_size_bytes = int(block_size_bytes)

        self._lock = threading.RLock()
        self.blocks_dir.mkdir(parents=True, exist_ok=True)
        self._index: dict[str, dict[str, Any]] = {}
        self._load_or_rebuild_index()

    @staticmethod
    def compute_sha256(data: bytes) -> str:
        """Calcula el digest hexadecimal SHA-256 de un arreglo de bytes."""
        return hashlib.sha256(data).hexdigest()

    def _block_path(self, block_id: str | int) -> Path:
        canonical = normalize_block_id(block_id)
        return self.blocks_dir / f"{canonical}.bin"

    def _load_or_rebuild_index(self) -> None:
        """Carga el índice de bloques o lo reconstruye desde los archivos .bin en disco."""
        with self._lock:
            disk_files = {p.stem: p for p in self.blocks_dir.glob("*.bin")}
            saved_meta: dict[str, dict[str, Any]] = {}

            if self.meta_path.exists():
                try:
                    raw = json.loads(self.meta_path.read_text(encoding="utf-8"))
                    if isinstance(raw, dict):
                        for key, info in raw.items():
                            if isinstance(info, dict):
                                saved_meta[normalize_block_id(key)] = info
                except (json.JSONDecodeError, OSError, ValueError):
                    saved_meta = {}

            rebuilt: dict[str, dict[str, Any]] = {}
            for block_id, path in disk_files.items():
                size = path.stat().st_size
                meta_info = saved_meta.get(block_id, {})
                sha = meta_info.get("sha256")
                if not isinstance(sha, str) or len(sha) != 64:
                    sha = self.compute_sha256(path.read_bytes())
                rebuilt[block_id] = {
                    "size_bytes": size,
                    "sha256": sha,
                }

            self._index = rebuilt
            self._save_index()

    def _save_index(self) -> None:
        """Guarda el índice de bloques de forma atómica."""
        self.base_dir.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.base_dir), prefix=".meta_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(self._index, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, self.meta_path)
        except Exception:
            if os.path.exists(tmp_name):
                try:
                    os.remove(tmp_name)
                except OSError:
                    pass
            raise

    def used_bytes(self) -> int:
        """Devuelve el total de bytes actualmente ocupados por los bloques."""
        with self._lock:
            return sum(int(item["size_bytes"]) for item in self._index.values())

    def free_bytes(self) -> int:
        """Devuelve los bytes disponibles dentro de la cuota."""
        with self._lock:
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
        """Devuelve la lista de IDs normalizados de bloques almacenados."""
        with self._lock:
            return sorted(self._index.keys())

    def list_block_files(self) -> list[str]:
        """Devuelve los nombres de archivo .bin presentes en disco."""
        with self._lock:
            return [f"{bid}.bin" for bid in sorted(self._index.keys())]

    def get_block_checksum(self, block_id: str | int) -> str:
        """Devuelve el SHA-256 registrado de un bloque."""
        canonical = normalize_block_id(block_id)
        with self._lock:
            if canonical not in self._index:
                raise BlockNotFoundError(f"Bloque no encontrado: {canonical}")
            return str(self._index[canonical]["sha256"])

    def write_block(
        self,
        block_id: str | int,
        data: bytes,
        expected_sha256: str | None = None,
    ) -> dict[str, Any]:
        """Guarda un bloque (hasta 1 MB) validando cuota y SHA-256 de forma atómica."""
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise TypeError("data debe ser de tipo bytes.")
        canonical = normalize_block_id(block_id)
        payload = bytes(data)

        if len(payload) > self.block_size_bytes:
            raise ValueError(
                f"El tamaño del bloque ({len(payload)} bytes) excede el máximo "
                f"de {self.block_size_bytes} bytes."
            )

        digest = self.compute_sha256(payload)
        if expected_sha256 is not None and digest != expected_sha256:
            raise BlockCorruptedError(
                f"SHA-256 no coincide al escribir {canonical}: "
                f"esperado {expected_sha256}, obtenido {digest}."
            )

        with self._lock:
            existing_size = (
                int(self._index[canonical]["size_bytes"])
                if canonical in self._index
                else 0
            )
            projected_used = self.used_bytes() - existing_size + len(payload)
            if projected_used > self.quota_bytes:
                raise QuotaExceededError(
                    f"Cuota insuficiente para {canonical}: se requieren {len(payload)} bytes "
                    f"y hay {self.free_bytes()} libres."
                )

            target_path = self._block_path(canonical)
            fd, tmp_name = tempfile.mkstemp(
                dir=str(self.blocks_dir), prefix=".blk_", suffix=".tmp"
            )
            try:
                with os.fdopen(fd, "wb") as f:
                    f.write(payload)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_name, target_path)
            except Exception:
                if os.path.exists(tmp_name):
                    try:
                        os.remove(tmp_name)
                    except OSError:
                        pass
                raise

            self._index[canonical] = {
                "size_bytes": len(payload),
                "sha256": digest,
            }
            self._save_index()

            return {
                "block_id": canonical,
                "block_file": f"{canonical}.bin",
                "size": len(payload),
                "size_bytes": len(payload),
                "sha256": digest,
                "used_mb": self.used_mb(),
                "free_mb": self.free_mb(),
            }

    def read_block(
        self,
        block_id: str | int,
        verify_integrity: bool = True,
    ) -> bytes:
        """Lee un bloque del disco y verifica su SHA-256 si verify_integrity=True."""
        canonical = normalize_block_id(block_id)
        with self._lock:
            if canonical not in self._index:
                raise BlockNotFoundError(f"Bloque no encontrado: {canonical}")

            path = self._block_path(canonical)
            if not path.exists():
                del self._index[canonical]
                self._save_index()
                raise BlockNotFoundError(f"Archivo de bloque ausente en disco: {canonical}")

            expected = str(self._index[canonical]["sha256"])
            data = path.read_bytes()

        if verify_integrity:
            actual = self.compute_sha256(data)
            if actual != expected:
                raise BlockCorruptedError(
                    f"Integridad comprometida en {canonical}: "
                    f"esperado {expected}, obtenido {actual}."
                )
        return data

    def verify_block(self, block_id: str | int) -> bool:
        """Verifica si un bloque existe y su SHA-256 coincide."""
        try:
            self.read_block(block_id, verify_integrity=True)
            return True
        except (BlockNotFoundError, BlockCorruptedError, ValueError):
            return False

    def delete_block(self, block_id: str | int) -> bool:
        """Elimina un bloque y libera espacio de la cuota."""
        canonical = normalize_block_id(block_id)
        with self._lock:
            path = self._block_path(canonical)
            existed = canonical in self._index or path.exists()
            if path.exists():
                path.unlink()
            if canonical in self._index:
                del self._index[canonical]
                self._save_index()
            return existed

    def stats(self) -> dict[str, Any]:
        """Devuelve un resumen de cuota y bloques almacenados."""
        with self._lock:
            return {
                "base_dir": str(self.base_dir),
                "quota_mb": self.quota_mb(),
                "used_mb": self.used_mb(),
                "free_mb": self.free_mb(),
                "used_bytes": self.used_bytes(),
                "quota_bytes": self.quota_bytes,
                "active_blocks": len(self._index),
                "blocks": self.list_blocks(),
                "block_files": self.list_block_files(),
            }