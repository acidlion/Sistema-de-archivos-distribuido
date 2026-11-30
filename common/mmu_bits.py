"""
Módulo de Unidad de Gestión de Memoria (MMU) Distribuida.
Maneja el empaquetado de PTE (V/M/R/L/E), traducción virtual a física
en dos saltos y formateo en BIN/DEC/HEX.
"""

BLOCK_SIZE = 1048576  # 1 MB = 2^20 bytes
OFFSET_BITS = 20
OFFSET_MASK = 0xFFFFF  # 2^20 - 1

# Máscaras de los 5 bits menos significativos (bits de control)
BIT_V = 1 << 0  # Bit 0: Válida (1 = bloque en nodo activo y sano, 0 = Page Fault)
BIT_M = 1 << 1  # Bit 1: Modificada / Dirty (pendiente de sincronización)
BIT_R = 1 << 2  # Bit 2: Referenciada (accedida recientemente)
BIT_L = 1 << 3  # Bit 3: Permiso de Lectura (r)
BIT_E = 1 << 4  # Bit 4: Permiso de Escritura (w)
CONTROL_MASK = 0x1F


def permissions_to_bits(permissions: str) -> int:
    """Convierte una cadena 'rwx' a los bits L y E correspondientes."""
    bits = 0
    if len(permissions) >= 1 and permissions[0] == "r":
        bits |= BIT_L
    if len(permissions) >= 2 and permissions[1] == "w":
        bits |= BIT_E
    return bits


def pack_pte(
    frame_num: int,
    valid: bool = True,
    modified: bool = False,
    referenced: bool = False,
    read: bool = True,
    write: bool = True,
) -> int:
    """Empaqueta el número de marco físico y los 5 bits de control en un entero."""
    if frame_num < 0:
        raise ValueError("El número de marco físico no puede ser negativo.")
    control = 0
    if valid:
        control |= BIT_V
    if modified:
        control |= BIT_M
    if referenced:
        control |= BIT_R
    if read:
        control |= BIT_L
    if write:
        control |= BIT_E
    return (frame_num << 5) | control


def unpack_pte(pte_value: int) -> dict:
    """Extrae el número de marco y el estado booleano de cada bit de control."""
    control = pte_value & CONTROL_MASK
    frame_num = pte_value >> 5
    return {
        "frame_num": frame_num,
        "V": bool(control & BIT_V),
        "M": bool(control & BIT_M),
        "R": bool(control & BIT_R),
        "L": bool(control & BIT_L),
        "E": bool(control & BIT_E),
        "control_bits": control,
        "control_bin": f"{control:05b}",
        "pte_hex": hex(pte_value),
    }


def update_pte_bits(
    pte_value: int,
    valid: bool | None = None,
    modified: bool | None = None,
    referenced: bool | None = None,
    read: bool | None = None,
    write: bool | None = None,
) -> int:
    """Actualiza selectivamente los bits de control manteniendo el número de marco."""
    unpacked = unpack_pte(pte_value)
    return pack_pte(
        frame_num=unpacked["frame_num"],
        valid=unpacked["V"] if valid is None else valid,
        modified=unpacked["M"] if modified is None else modified,
        referenced=unpacked["R"] if referenced is None else referenced,
        read=unpacked["L"] if read is None else read,
        write=unpacked["E"] if write is None else write,
    )


def sync_pte_permissions(pte_value: int, permissions: str) -> int:
    """Sincroniza los bits L y E de una PTE a partir de permisos estilo UNIX ('rwx')."""
    can_read = len(permissions) >= 1 and permissions[0] == "r"
    can_write = len(permissions) >= 2 and permissions[1] == "w"
    return update_pte_bits(pte_value, read=can_read, write=can_write)


def decompose_virtual_address(virtual_offset: int, block_size: int = BLOCK_SIZE) -> tuple[int, int]:
    """Paso A: Descompone desplazamiento virtual D en (num_pagina, offset_interno)."""
    if virtual_offset < 0:
        raise ValueError("El desplazamiento virtual D no puede ser negativo.")
    if block_size == BLOCK_SIZE:
        return virtual_offset >> OFFSET_BITS, virtual_offset & OFFSET_MASK
    return virtual_offset // block_size, virtual_offset % block_size


def translate_virtual_address(
    virtual_offset: int,
    page_table: list[list[int]],
    operation: str = "read",
    block_size: int = BLOCK_SIZE,
) -> dict:
    """
    Algoritmo de traducción en dos saltos con validación de permisos y failover.
    operation: 'read' (verifica L=1) o 'write' (verifica E=1).
    """
    page_num, offset = decompose_virtual_address(virtual_offset, block_size)

    if page_num >= len(page_table):
        raise IndexError(f"Page Fault fatal: página {page_num} fuera de rango.")

    ptes = page_table[page_num]
    if not ptes:
        raise ValueError(f"Page Fault fatal: página {page_num} sin PTEs asignadas.")

    # Verificar permisos en la entrada primaria
    primary_info = unpack_pte(ptes[0])
    if operation == "read" and not primary_info["L"]:
        raise PermissionError("Permiso denegado: bit de lectura (L) en 0.")
    if operation == "write" and not primary_info["E"]:
        raise PermissionError("Permiso denegado: bit de escritura (E) en 0.")

    # Buscar primera PTE válida (V=1); si la primaria cayó (V=0), ocurre failover
    selected_pte = None
    selected_info = None
    page_fault_failover = False

    for idx, pte in enumerate(ptes):
        info = unpack_pte(pte)
        if info["V"]:
            selected_pte = pte
            selected_info = info
            if idx > 0:
                page_fault_failover = True
            break

    if selected_info is None:
        raise RuntimeError(f"Page Fault crítico: ninguna réplica válida (V=1) para página {page_num}.")

    frame_num = selected_info["frame_num"]
    physical_global_addr = (frame_num * block_size) + offset

    return {
        "page_num": page_num,
        "offset": offset,
        "frame_num": frame_num,
        "pte_raw": selected_pte,
        "bits": selected_info,
        "failover_used": page_fault_failover,
        "local_filename": f"blk_{frame_num:05d}.bin",
        "formatted": format_inspection_data(
            virtual_offset, physical_global_addr, page_num, frame_num, offset, selected_info
        ),
    }


def format_inspection_data(
    virtual_addr: int,
    physical_addr: int,
    page_num: int,
    frame_num: int,
    offset: int,
    bits_info: dict,
) -> dict:
    """Formatea los valores en Binario, Decimal y Hexadecimal para `stat` y GUI."""
    def _fmt(val: int, bin_width: int = 32) -> dict:
        return {
            "dec": val,
            "hex": hex(val),
            "bin": f"0b{val:0{bin_width}b}",
        }

    return {
        "virtual_address": _fmt(virtual_addr, 32),
        "physical_address": _fmt(physical_addr, 32),
        "page_num": _fmt(page_num, 16),
        "frame_num": _fmt(frame_num, 16),
        "offset": _fmt(offset, 20),
        "control_bits": {
            "V": int(bits_info["V"]),
            "M": int(bits_info["M"]),
            "R": int(bits_info["R"]),
            "L": int(bits_info["L"]),
            "E": int(bits_info["E"]),
            "bin": bits_info["control_bin"],
            "hex": hex(bits_info["control_bits"]),
            "dec": bits_info["control_bits"],
        },
    }
