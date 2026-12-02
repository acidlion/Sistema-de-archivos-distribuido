"""
Protocolo binario sobre TCP con framing de longitud fija (4 bytes uint32 Big-Endian)
para transportar encabezados JSON UTF-8 y bloques binarios de hasta 1 MB sin
fragmentación ni paquetes pegados.
"""

import json
import socket
import struct
from typing import Any, Dict, Optional, Tuple

# Constantes de framing y límites de seguridad
HEADER_LEN_BYTES = 4
HEADER_FORMAT = "!I"  # Entero sin signo de 32 bits en orden de red (Big-Endian)
MAX_HEADER_SIZE = 512 * 1024         # 512 KB (permite snapshots JSON completos en REQUEST_SYNC)
MAX_PAYLOAD_SIZE = 2 * 1024 * 1024   # 2 MB máximo por trama (margen sobre 1 MB)
DEFAULT_TIMEOUT = 10.0


class Actions:
    """Constantes de las acciones soportadas en el protocolo distribuido."""
    PING = "PING"
    REGISTER_NODE = "REGISTER_NODE"
    HEARTBEAT = "HEARTBEAT"
    ALLOCATE_WRITE = "ALLOCATE_WRITE"
    PUT_BLOCK = "PUT_BLOCK"
    COMMIT_WRITE = "COMMIT_WRITE"
    GET_FILE_PLAN = "GET_FILE_PLAN"
    GET_BLOCK = "GET_BLOCK"
    REPLICATE_BLOCK = "REPLICATE_BLOCK"
    DELETE_BLOCK = "DELETE_BLOCK"
    VERIFY_BLOCK = "VERIFY_BLOCK"
    STATS = "STATS"
    FS_CMD = "FS_CMD"
    SYNC_META = "SYNC_META"
    # Acciones de clúster simétrico y elección de líder (Algoritmo Bully)
    REGISTER_PEER = "REGISTER_PEER"
    REQUEST_SYNC = "REQUEST_SYNC"
    ELECTION = "ELECTION"
    COORDINATOR = "COORDINATOR"


class ProtocolError(Exception):
    """Error producido por tramas malformadas, tamaños inválidos o fallos de red."""


def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    """
    Lee exactamente `num_bytes` desde el socket TCP acumulando en bucle
    para evitar lecturas parciales en bloques grandes.
    """
    if num_bytes == 0:
        return b""

    chunks = bytearray()
    while len(chunks) < num_bytes:
        try:
            data = sock.recv(num_bytes - len(chunks))
        except socket.timeout as exc:
            raise ProtocolError("Timeout esperando datos en el socket TCP") from exc
        except OSError as exc:
            raise ProtocolError(f"Error de lectura en socket TCP: {exc}") from exc

        if not data:
            raise ConnectionError(
                f"Conexión cerrada prematuramente (recibidos {len(chunks)}/{num_bytes} bytes)"
            )
        chunks.extend(data)

    return bytes(chunks)


def send_message(
    sock: socket.socket,
    header: Dict[str, Any],
    payload: bytes = b"",
) -> None:
    """
    Serializa y envía una trama completa por el socket:
      [4 bytes len(header_json)] + [header_json UTF-8] + [payload binario]
    """
    if not isinstance(payload, (bytes, bytearray, memoryview)):
        raise ProtocolError("El payload binario debe ser de tipo bytes o bytearray")

    payload_len = len(payload)
    if payload_len > MAX_PAYLOAD_SIZE:
        raise ProtocolError(
            f"Payload excede el tamaño máximo permitido ({payload_len} > {MAX_PAYLOAD_SIZE})"
        )

    wire_header = dict(header)
    wire_header["payload_size"] = payload_len

    try:
        header_bytes = json.dumps(wire_header, ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProtocolError(f"No se pudo serializar el encabezado JSON: {exc}") from exc

    header_len = len(header_bytes)
    if header_len > MAX_HEADER_SIZE:
        raise ProtocolError(
            f"Encabezado JSON excede el límite permitido ({header_len} > {MAX_HEADER_SIZE})"
        )

    prefix = struct.pack(HEADER_FORMAT, header_len)

    try:
        sock.sendall(prefix + header_bytes)
        if payload_len > 0:
            sock.sendall(payload)
    except OSError as exc:
        raise ProtocolError(f"Error enviando trama TCP: {exc}") from exc


def recv_message(sock: socket.socket) -> Tuple[Dict[str, Any], bytes]:
    """
    Recibe y decodifica una trama completa desde el socket.
    Retorna la tupla (header_dict, payload_bytes).
    """
    raw_len = recv_exact(sock, HEADER_LEN_BYTES)
    (header_len,) = struct.unpack(HEADER_FORMAT, raw_len)

    if header_len == 0 or header_len > MAX_HEADER_SIZE:
        raise ProtocolError(f"Longitud de encabezado inválida: {header_len} bytes")

    raw_header = recv_exact(sock, header_len)
    try:
        header = json.loads(raw_header.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"Encabezado JSON corrupto: {exc}") from exc

    if not isinstance(header, dict):
        raise ProtocolError("El encabezado decodificado no es un objeto JSON válido")

    payload_size = int(header.get("payload_size", 0))
    if payload_size < 0 or payload_size > MAX_PAYLOAD_SIZE:
        raise ProtocolError(f"Tamaño de payload inválido en encabezado: {payload_size}")

    payload = recv_exact(sock, payload_size) if payload_size > 0 else b""
    return header, payload


def send_request(
    host: str,
    port: int,
    header: Dict[str, Any],
    payload: bytes = b"",
    timeout: float = DEFAULT_TIMEOUT,
) -> Tuple[Dict[str, Any], bytes]:
    """
    Abre una conexión TCP efímera hacia (host, port), envía una solicitud
    y espera la trama de respuesta completa.
    """
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.settimeout(timeout)
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
            send_message(sock, header, payload)
            return recv_message(sock)
    except OSError as exc:
        raise ProtocolError(f"No se pudo conectar con {host}:{port} -> {exc}") from exc


def make_ok_response(
    data: Optional[Dict[str, Any]] = None,
    message: str = "OK",
) -> Dict[str, Any]:
    """Construye un diccionario estándar de respuesta exitosa."""
    resp: Dict[str, Any] = {"status": "OK", "message": message}
    if data:
        resp.update(data)
    return resp


def make_error_response(
    error_code: str,
    message: str,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Construye un diccionario estándar de respuesta con error.
    Incluye tanto 'error' (contrato de client/api.py) como 'message'.
    """
    resp: Dict[str, Any] = {
        "status": "ERROR",
        "error_code": error_code,
        "error": message,
        "message": message,
    }
    if extra:
        resp.update(extra)
    return resp


# Alias esperados por client/api.py (Integrante 4)
send_msg = send_message
recv_msg = recv_message