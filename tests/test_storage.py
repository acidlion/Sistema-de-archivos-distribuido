"""
tests/test_storage.py
Pruebas unitarias de almacenamiento local del DataNode (datanode/storage.py).
"""
import os
import tempfile
import threading
import unittest
from pathlib import Path

from datanode.storage import (
    DEFAULT_BLOCK_SIZE_BYTES,
    BlockCorruptedError,
    BlockNotFoundError,
    BlockStorage,
    QuotaExceededError,
    normalize_block_id,
)


class BlockStorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.storage_dir = Path(self.tmp.name) / "espacioCompartido"

    def test_normalize_block_id_variants(self):
        self.assertEqual(normalize_block_id(42), "blk_00042")
        self.assertEqual(normalize_block_id("42"), "blk_00042")
        self.assertEqual(normalize_block_id("blk_00042"), "blk_00042")
        self.assertEqual(normalize_block_id("blk_00042.bin"), "blk_00042")
        with self.assertRaises(ValueError):
            normalize_block_id(-1)
        with self.assertRaises(ValueError):
            normalize_block_id("")

    def test_write_read_delete_and_no_double_extension(self):
        st = BlockStorage(base_dir=self.storage_dir, quota_mb=5)
        payload = os.urandom(DEFAULT_BLOCK_SIZE_BYTES)
        sha = st.compute_sha256(payload)

        info = st.write_block("blk_00007.bin", payload, expected_sha256=sha)
        self.assertEqual(info["block_id"], "blk_00007")
        self.assertEqual(info["block_file"], "blk_00007.bin")
        self.assertTrue((self.storage_dir / "blk_00007.bin").is_file())
        self.assertFalse((self.storage_dir / "blk_00007.bin.bin").exists())

        # Lectura aceptando entero, nombre base o nombre con .bin
        self.assertEqual(st.read_block(7), payload)
        self.assertEqual(st.read_block("blk_00007"), payload)
        self.assertEqual(st.read_block("blk_00007.bin"), payload)
        self.assertEqual(st.get_block_checksum(7), sha)
        self.assertTrue(st.verify_block(7))

        self.assertTrue(st.delete_block(7))
        self.assertFalse(st.delete_block(7))
        with self.assertRaises(BlockNotFoundError):
            st.read_block(7)

    def test_block_exceeding_1mb_is_rejected(self):
        st = BlockStorage(base_dir=self.storage_dir, quota_mb=5)
        oversized = b"x" * (DEFAULT_BLOCK_SIZE_BYTES + 1)
        with self.assertRaises(ValueError):
            st.write_block(0, oversized)

    def test_quota_enforcement_and_overwrite_reuses_space(self):
        st = BlockStorage(base_dir=self.storage_dir, quota_mb=2)
        one_mb = b"A" * DEFAULT_BLOCK_SIZE_BYTES

        st.write_block(0, one_mb)
        st.write_block(1, one_mb)
        self.assertEqual(st.free_bytes(), 0)

        # Un tercer bloque de 1 MB debe superar la cuota de 2 MB
        with self.assertRaises(QuotaExceededError):
            st.write_block(2, one_mb)

        # Sobrescribir el bloque 1 con otro bloque de 1 MB sí debe caber
        new_data = b"B" * DEFAULT_BLOCK_SIZE_BYTES
        st.write_block(1, new_data)
        self.assertEqual(st.read_block(1), new_data)

        # Tras eliminar bloque 0, ahora sí cabe el bloque 2
        st.delete_block(0)
        st.write_block(2, one_mb)
        self.assertEqual(st.stats()["active_blocks"], 2)

    def test_sha256_mismatch_on_write_and_silent_corruption_on_disk(self):
        st = BlockStorage(base_dir=self.storage_dir, quota_mb=5)
        data = b"contenido integro de prueba" * 100

        with self.assertRaises(BlockCorruptedError):
            st.write_block(10, data, expected_sha256="0" * 64)
        self.assertFalse((self.storage_dir / "blk_00010.bin").exists())

        st.write_block(10, data)
        # Corrupción silenciosa directa en disco
        blk_path = self.storage_dir / "blk_00010.bin"
        raw = bytearray(blk_path.read_bytes())
        raw[0] ^= 0xFF
        blk_path.write_bytes(bytes(raw))

        self.assertFalse(st.verify_block(10))
        with self.assertRaises(BlockCorruptedError):
            st.read_block(10, verify_integrity=True)

    def test_index_rebuild_when_meta_file_is_deleted(self):
        st1 = BlockStorage(base_dir=self.storage_dir, quota_mb=5)
        data0 = b"bloque cero"
        data1 = b"bloque uno"
        st1.write_block(0, data0)
        st1.write_block(1, data1)

        # Borra storage_meta.json y recarga desde los .bin existentes
        (self.storage_dir / "storage_meta.json").unlink()
        st2 = BlockStorage(base_dir=self.storage_dir, quota_mb=5)
        self.assertEqual(st2.list_blocks(), ["blk_00000", "blk_00001"])
        self.assertEqual(st2.read_block(0), data0)
        self.assertEqual(st2.read_block(1), data1)

    def test_concurrent_multithreaded_writes_and_reads(self):
        st = BlockStorage(base_dir=self.storage_dir, quota_mb=16)
        errors = []

        def worker(idx: int):
            try:
                payload = os.urandom(256 * 1024)  # 256 KB
                sha = st.compute_sha256(payload)
                st.write_block(idx, payload, expected_sha256=sha)
                got = st.read_block(idx, verify_integrity=True)
                if got != payload:
                    errors.append(f"bloque {idx} corrupto")
            except Exception as exc:  # noqa: BLE001
                errors.append(f"hilo {idx}: {exc!r}")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        self.assertEqual(errors, [])
        self.assertEqual(st.stats()["active_blocks"], 12)


if __name__ == "__main__":
    unittest.main()