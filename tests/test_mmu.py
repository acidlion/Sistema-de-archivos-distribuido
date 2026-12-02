"""
tests/test_mmu.py
Pruebas unitarias de la MMU distribuida a nivel de bits (common/mmu_bits.py).
"""
import unittest

from common.mmu_bits import (
    BIT_E,
    BIT_L,
    BIT_M,
    BIT_R,
    BIT_V,
    BLOCK_SIZE,
    decompose_virtual_address,
    pack_pte,
    permissions_to_bits,
    sync_pte_permissions,
    translate_virtual_address,
    unpack_pte,
    update_pte_bits,
)


class MMUBitsTests(unittest.TestCase):
    def test_pack_and_unpack_pte_roundtrip(self):
        pte = pack_pte(
            frame_num=73,
            valid=True,
            modified=True,
            referenced=False,
            read=True,
            write=False,
        )
        # (73 << 5) | (BIT_V | BIT_M | BIT_L) = 2336 | 11 = 2347
        self.assertEqual(pte, (73 << 5) | (BIT_V | BIT_M | BIT_L))

        info = unpack_pte(pte)
        self.assertEqual(info["frame_num"], 73)
        self.assertTrue(info["V"])
        self.assertTrue(info["M"])
        self.assertFalse(info["R"])
        self.assertTrue(info["L"])
        self.assertFalse(info["E"])
        self.assertEqual(info["control_bits"], BIT_V | BIT_M | BIT_L)
        self.assertEqual(info["control_bin"], "01011")
        self.assertEqual(info["pte_hex"], hex(pte))

    def test_negative_frame_raises_value_error(self):
        with self.assertRaises(ValueError):
            pack_pte(frame_num=-1)

    def test_update_pte_bits_preserves_frame_and_other_flags(self):
        original = pack_pte(frame_num=120, valid=True, modified=False, referenced=False, read=True, write=True)
        # Simula caída de nodo (V=0) y marca referenciada (R=1)
        updated = update_pte_bits(original, valid=False, referenced=True)
        info = unpack_pte(updated)
        self.assertEqual(info["frame_num"], 120)
        self.assertFalse(info["V"])
        self.assertFalse(info["M"])
        self.assertTrue(info["R"])
        self.assertTrue(info["L"])
        self.assertTrue(info["E"])

    def test_permissions_to_bits_and_sync_pte(self):
        self.assertEqual(permissions_to_bits("rwx"), BIT_L | BIT_E)
        self.assertEqual(permissions_to_bits("r--"), BIT_L)
        self.assertEqual(permissions_to_bits("-w-"), BIT_E)
        self.assertEqual(permissions_to_bits("---"), 0)

        pte = pack_pte(frame_num=15, valid=True, modified=True, referenced=True, read=True, write=True)
        readonly_pte = sync_pte_permissions(pte, "r--")
        info = unpack_pte(readonly_pte)
        self.assertEqual(info["frame_num"], 15)
        self.assertTrue(info["V"])
        self.assertTrue(info["M"])
        self.assertTrue(info["R"])
        self.assertTrue(info["L"])
        self.assertFalse(info["E"])

    def test_decompose_virtual_address_1mb_and_custom_size(self):
        # 2 MB + 4096 bytes -> página 2, offset 4096
        page, off = decompose_virtual_address(2 * BLOCK_SIZE + 4096)
        self.assertEqual((page, off), (2, 4096))

        # Último byte de la página 0
        page0, off0 = decompose_virtual_address(BLOCK_SIZE - 1)
        self.assertEqual((page0, off0), (0, BLOCK_SIZE - 1))

        # Tamaño de página distinto a 1 MB
        self.assertEqual(decompose_virtual_address(135, block_size=64), (2, 7))

        with self.assertRaises(ValueError):
            decompose_virtual_address(-1)

    def test_translate_normal_and_formatting_bases(self):
        pte_p0 = pack_pte(frame_num=5, valid=True, read=True, write=True)
        pte_r0 = pack_pte(frame_num=72, valid=True, read=True, write=True)
        page_table = [[pte_p0, pte_r0]]

        virtual_offset = 0x1A3F
        res = translate_virtual_address(virtual_offset, page_table, operation="read")

        self.assertEqual(res["page_num"], 0)
        self.assertEqual(res["offset"], virtual_offset)
        self.assertEqual(res["frame_num"], 5)
        self.assertFalse(res["failover_used"])
        self.assertEqual(res["local_filename"], "blk_00005.bin")

        expected_phys = 5 * BLOCK_SIZE + virtual_offset
        fmt = res["formatted"]
        self.assertEqual(fmt["virtual_address"]["dec"], virtual_offset)
        self.assertEqual(fmt["virtual_address"]["hex"], hex(virtual_offset))
        self.assertTrue(fmt["virtual_address"]["bin"].startswith("0b"))
        self.assertEqual(fmt["physical_address"]["dec"], expected_phys)
        self.assertEqual(fmt["physical_address"]["hex"], hex(expected_phys))
        self.assertEqual(fmt["control_bits"]["V"], 1)
        self.assertEqual(fmt["control_bits"]["L"], 1)
        self.assertEqual(fmt["control_bits"]["E"], 1)

    def test_translate_failover_when_primary_invalid(self):
        pte_primary_down = pack_pte(frame_num=10, valid=False, read=True, write=True)
        pte_replica_up = pack_pte(frame_num=88, valid=True, read=True, write=True)
        page_table = [[pte_primary_down, pte_replica_up]]

        res = translate_virtual_address(512, page_table, operation="read")
        self.assertTrue(res["failover_used"])
        self.assertEqual(res["frame_num"], 88)
        self.assertEqual(res["local_filename"], "blk_00088.bin")

    def test_translate_permission_denied(self):
        pte_no_read = pack_pte(frame_num=3, valid=True, read=False, write=True)
        with self.assertRaises(PermissionError):
            translate_virtual_address(0, [[pte_no_read]], operation="read")

        pte_no_write = pack_pte(frame_num=3, valid=True, read=True, write=False)
        with self.assertRaises(PermissionError):
            translate_virtual_address(0, [[pte_no_write]], operation="write")

    def test_translate_fatal_page_faults(self):
        pte_dead_1 = pack_pte(frame_num=1, valid=False, read=True, write=True)
        pte_dead_2 = pack_pte(frame_num=71, valid=False, read=True, write=True)

        # Todas las réplicas caídas
        with self.assertRaises(RuntimeError):
            translate_virtual_address(0, [[pte_dead_1, pte_dead_2]], operation="read")

        # Página fuera de rango
        with self.assertRaises(IndexError):
            translate_virtual_address(BLOCK_SIZE, [[pte_dead_1]], operation="read")

        # Página sin entradas PTE
        with self.assertRaises(ValueError):
            translate_virtual_address(0, [[]], operation="read")


if __name__ == "__main__":
    unittest.main()