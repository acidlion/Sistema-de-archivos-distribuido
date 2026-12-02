"""
API del cliente del sistema de archivos distribuido. La usan tanto la CLI
(client/cli.py) como la GUI (client/gui.py).

CONTRATO DE RED (JSON dentro de la trama binaria, ver common/protocol.py)
=========================================================================
Trama:  [uint32 BE: len(header)] [header JSON UTF-8] [payload opcional]
El header JSON SIEMPRE lleva "payload_size" (bytes del payload que sigue).
Toda petición lleva "action"; toda respuesta lleva "status": "OK" | "ERROR"
y, si es ERROR, "error" (texto) y opcionalmente "error_code"
(EACCES, ENOENT, EEXIST, ENOSPC, EIO).

Cliente -> Coordinador
  ALLOCATE_WRITE  {path, size_bytes, num_blocks}
      <- {txn_id, plan:[{page, targets:[{frame,node_id,host,port}, ...]}]}
         (targets[0] = primario, targets[1:] = réplicas, en nodos distintos)
  COMMIT_WRITE    {txn_id, path, blocks:[{page, sha256, size, frames:[...]}]}
  GET_FILE_PLAN   {path}
      <- {inode:{size_bytes, perms, ...},
          pages:[{page, sha256, size,
                  locations:[{frame,node_id,host,port,valid}, ...]}]}
  FS_CMD          {cmd, args:[str]}       cmd ∈ ls, mkdir, rm, chmod, stat,
                                          df, nodes, blocks
      <- {output: "texto listo para imprimir"  (opcional),
          data:   {...estructurado, ver abajo...}}
        ls     data.entries = [{name,type(FILE|DIR),size,perms,blocks,inode_id}]
        nodes  data.nodes   = [{node_id,host,port,capacity_mb,used_mb,
                                state(ACTIVO|CAIDO),frame_start,frame_end}]
        blocks data.frames  = [{frame,node_id,state(FREE|PRIMARY|REPLICA|DOWN),
                                path?,page?}]
Cliente -> DataNode
  PUT_BLOCK  {txn_id, frame, sha256, size} + payload (<= 1 MB)
  GET_BLOCK  {frame}  <- {sha256, size} + payload

Los permisos (L/E de la PTE, r/w de i-nodo) y los Page Faults los resuelve el
Coordinador; el cliente solo traduce errores EACCES/ENOENT/... a excepciones.
"""
from __future__ import annotations

import hashlib
import json
import os
import posixpath
import socket
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Optional, Tuple

from common.config_loader import Config, load_config

# --------------------------------------------------------------------------
# Framing TCP. Se usa common.protocol (Integrante 2) si expone send_msg/recv_msg;
# si no, se usa esta implementación equivalente (mismo formato en el cable).
# --------------------------------------------------------------------------
try:
    from common.protocol import recv_msg, send_msg  # type: ignore
except ImportError:  # pragma: no cover - depende del avance del Integrante 2
    _MAX_HEADER = 1 << 20
    _MAX_PAYLOAD = 16 << 20

    def _recv_exact(sock: socket.socket, n: int) -> bytes:
        buf = bytearray(n)
        view = memoryview(buf)
        got = 0
        while got < n:
            r = sock.recv_into(view[got:], min(n - got, 1 << 20))
            if r == 0:
                raise ConnectionError("conexión cerrada por el otro extremo")
            got += r
        return bytes(buf)

    def send_msg(sock: socket.socket, header: dict, payload: bytes = b"") -> None:
        header = dict(header)
        header["payload_size"] = len(payload)
        raw = json.dumps(header).encode("utf-8")
        sock.sendall(struct.pack(">I", len(raw)) + raw)
        if payload:
            sock.sendall(payload)

    def recv_msg(sock: socket.socket) -> Tuple[dict, bytes]:
        (hlen,) = struct.unpack(">I", _recv_exact(sock, 4))
        if hlen > _MAX_HEADER:
            raise ValueError(f"header demasiado grande ({hlen} bytes)")
        header = json.loads(_recv_exact(sock, hlen).decode("utf-8"))
        size = int(header.get("payload_size", 0))
        if size < 0 or size > _MAX_PAYLOAD:
            raise ValueError(f"payload fuera de rango ({size} bytes)")
        return header, (_recv_exact(sock, size) if size else b"")


# ------------------------------------------------------------------ errores
class DFSError(Exception):
    code = ""

    def __init__(self, message: str, code: Optional[str] = None):
        super().__init__(message)
        if code:
            self.code = code


class DFSConnectionError(DFSError):
    code = "ECONN"

    def __init__(self, message: str, sent: bool = False):
        super().__init__(message)
        self.sent = sent          # True si la petición ya pudo haber llegado


class DFSPermissionError(DFSError):
    code = "EACCES"


class DFSNotFound(DFSError):
    code = "ENOENT"


class DFSExists(DFSError):
    code = "EEXIST"


class DFSNoSpace(DFSError):
    code = "ENOSPC"


class DFSIntegrityError(DFSError):
    code = "EIO"


_ERROR_CLASSES = {c.code: c for c in
                  (DFSPermissionError, DFSNotFound, DFSExists, DFSNoSpace, DFSIntegrityError)}
_READONLY_CMDS = {"ls", "stat", "df", "nodes", "blocks"}

ProgressFn = Callable[[int, int], None]     # (bloques_hechos, bloques_totales)


def normalize_path(path: str) -> str:
    """Convierte cualquier ruta en absoluta y limpia: 'a//b/../c' -> '/a/c'."""
    p = "/" + str(path or "").replace("\\", "/").strip("/")
    return posixpath.normpath(p)


def _is_idempotent(header: dict) -> bool:
    action = header.get("action")
    return (action in ("GET_FILE_PLAN", "COMMIT_WRITE", "GET_BLOCK", "PUT_BLOCK")
            or (action == "FS_CMD" and header.get("cmd") in _READONLY_CMDS))


# ------------------------------------------------------------------ cliente
class DFSClient:
    def __init__(self, config: Optional[Config] = None,
                 coordinator: Optional[Tuple[str, int]] = None,
                 standby=None):
        """standby: None -> usar config; False -> sin Standby; (host, puerto)."""
        self.cfg = config or load_config()
        self.block_size = self.cfg.block_size
        self.timeout = self.cfg.client_timeout
        self.retries = self.cfg.client_retries
        self.workers = self.cfg.parallel_transfers

        self._addr_lock = threading.Lock()
        self._coord_addrs = [tuple(coordinator) if coordinator else self.cfg.coordinator_addr]
        if standby is None:
            standby = self.cfg.standby_addr
        if standby and tuple(standby) not in self._coord_addrs:
            self._coord_addrs.append(tuple(standby))

        self.stats = {"failovers": 0, "corrupt_blocks": 0, "retries": 0}
        self._stats_lock = threading.Lock()

    # ---------------------------------------------------------- transporte
    def _bump(self, key: str) -> None:
        with self._stats_lock:
            self.stats[key] += 1

    def _request(self, addr, header: dict, payload: bytes = b"") -> Tuple[dict, bytes]:
        """Una conexión TCP corta por petición (simple y segura entre hilos)."""
        try:
            sock = socket.create_connection(addr, timeout=self.timeout)
        except OSError as exc:
            raise DFSConnectionError(f"{addr[0]}:{addr[1]} inaccesible ({exc})") from exc
        try:
            with sock:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                send_msg(sock, header, payload)
                return recv_msg(sock)
        except (OSError, ValueError, struct.error) as exc:
            raise DFSConnectionError(
                f"{addr[0]}:{addr[1]}: conexión interrumpida ({exc})", sent=True) from exc

    @staticmethod
    def _check(resp: dict) -> dict:
        if resp.get("status") == "OK":
            return resp
        msg = resp.get("error") or "error desconocido"
        cls = _ERROR_CLASSES.get(resp.get("error_code", ""), DFSError)
        raise cls(msg, resp.get("error_code") or None)

    def _learn_peers(self, peers) -> None:
        """Registra dinámicamente los coordinadores candidatos anunciados por el clúster."""
        if not isinstance(peers, list):
            return
        with self._addr_lock:
            for item in peers:
                if isinstance(item, (list, tuple)) and len(item) == 2:
                    addr = (str(item[0]), int(item[1]))
                    if addr[0] not in ("", "0.0.0.0") and addr[1] > 0 and addr not in self._coord_addrs:
                        self._coord_addrs.append(addr)

    def _coord(self, header: dict, payload: bytes = b"") -> dict:
        """Petición al Coordinador con reintentos, seguimiento de REDIRECT y descubrimiento de pares."""
        idem = _is_idempotent(header)
        last: Optional[Exception] = None
        for attempt in range(self.retries + 1):
            with self._addr_lock:
                addrs = list(self._coord_addrs)

            tried = set()
            idx = 0
            while idx < len(addrs):
                addr = addrs[idx]
                idx += 1
                if addr in tried:
                    continue
                tried.add(addr)

                try:
                    resp, _ = self._request(addr, header, payload)
                except DFSConnectionError as exc:
                    last = exc
                    if exc.sent and not idem:      # evita duplicar ALLOCATE/mkdir/rm...
                        raise
                    continue

                self._learn_peers(resp.get("peers"))

                if resp.get("status") != "OK":
                    code = resp.get("error_code")
                    if code == "REDIRECT" and isinstance(resp.get("leader"), (list, tuple)):
                        ldr = (str(resp["leader"][0]), int(resp["leader"][1]))
                        with self._addr_lock:
                            if ldr in self._coord_addrs:
                                self._coord_addrs.remove(ldr)
                            self._coord_addrs.insert(0, ldr)
                        if ldr not in tried:
                            addrs.insert(idx, ldr)
                        continue
                    if code == "STANDBY_READ_ONLY":
                        last = DFSError(resp.get("error") or "elección de líder en curso", code)
                        with self._addr_lock:
                            for candidate in self._coord_addrs:
                                if candidate not in tried and candidate not in addrs:
                                    addrs.append(candidate)
                        continue

                with self._addr_lock:              # el líder que respondió pasa al frente
                    if addr in self._coord_addrs:
                        self._coord_addrs.remove(addr)
                        self._coord_addrs.insert(0, addr)
                return self._check(resp)

            if attempt < self.retries:
                self._bump("retries")
                time.sleep(0.2 * (attempt + 1))
        raise DFSConnectionError(f"No se pudo contactar al Coordinador ({last})")

    def _parallel(self, fn, items):
        if not items:
            return []
        with ThreadPoolExecutor(max_workers=max(1, min(self.workers, len(items)))) as pool:
            futures = [pool.submit(fn, it) for it in items]
            try:
                return [f.result() for f in futures]
            except BaseException:
                for f in futures:
                    f.cancel()
                raise

    # ----------------------------------------------------- comandos de FS
    def fs_cmd(self, cmd: str, *args) -> dict:
        return self._coord({"action": "FS_CMD", "cmd": cmd, "args": [str(a) for a in args]})

    def ls(self, path: str = "/", long: bool = False) -> dict:
        return self.fs_cmd("ls", *(["-l"] if long else []), normalize_path(path))

    def mkdir(self, path: str) -> dict:
        return self.fs_cmd("mkdir", normalize_path(path))

    def rm(self, path: str) -> dict:
        return self.fs_cmd("rm", normalize_path(path))

    def chmod(self, perms: str, path: str) -> dict:
        return self.fs_cmd("chmod", perms, normalize_path(path))

    def stat(self, path: str, offset: Optional[int] = None) -> dict:
        extra = [] if offset is None else [offset]
        return self.fs_cmd("stat", normalize_path(path), *extra)

    def df(self) -> dict:
        return self.fs_cmd("df")

    def nodes(self) -> dict:
        return self.fs_cmd("nodes")

    def blocks(self) -> dict:
        return self.fs_cmd("blocks")

    def get_file_plan(self, path: str) -> dict:
        return self._coord({"action": "GET_FILE_PLAN", "path": normalize_path(path)})

    # ------------------------------------------------------------------ put
    def put(self, local_path: str, remote_path: str,
            progress: Optional[ProgressFn] = None) -> dict:
        """Sube un archivo: ALLOCATE_WRITE -> PUT_BLOCK (primario+réplicas) -> COMMIT_WRITE.

        El i-nodo solo se hace visible tras el COMMIT; si algo falla antes, los
        marcos reservados caducan y el recolector de basura del Coordinador
        los libera (escritura atómica).
        """
        if not os.path.isfile(local_path):
            raise DFSNotFound(f"Archivo local inexistente: {local_path}")
        B = self.block_size
        if remote_path.endswith("/") or normalize_path(remote_path) == "/":
            remote_path = posixpath.join(normalize_path(remote_path), os.path.basename(local_path))
        remote = normalize_path(remote_path)
        size = os.path.getsize(local_path)
        n_blocks = -(-size // B)
        t0 = time.time()

        alloc = self._coord({"action": "ALLOCATE_WRITE", "path": remote,
                             "size_bytes": size, "num_blocks": n_blocks})
        txn = alloc["txn_id"]
        plan = sorted(alloc.get("plan", []), key=lambda e: e["page"])
        if [e["page"] for e in plan] != list(range(n_blocks)) or any(not e["targets"] for e in plan):
            raise DFSError("El Coordinador devolvió un plan de escritura inconsistente")

        done = 0
        lock = threading.Lock()

        def upload(entry: dict) -> dict:
            nonlocal done
            page = entry["page"]
            with open(local_path, "rb") as fh:
                fh.seek(page * B)
                data = fh.read(B)
            digest = hashlib.sha256(data).hexdigest()
            for target in entry["targets"]:            # primario y réplica(s)
                self._put_block(target, txn, data, digest)
            with lock:
                done += 1
                if progress:
                    progress(done, n_blocks)
            return {"page": page, "sha256": digest, "size": len(data),
                    "frames": [t["frame"] for t in entry["targets"]]}

        blocks = self._parallel(upload, plan)
        self._coord({"action": "COMMIT_WRITE", "txn_id": txn, "path": remote, "blocks": blocks})
        if progress and n_blocks == 0:
            progress(0, 0)
        return {"path": remote, "size_bytes": size, "blocks": n_blocks,
                "replicas": min((len(e["targets"]) for e in plan), default=0),
                "seconds": time.time() - t0}

    def _put_block(self, target: dict, txn: str, data: bytes, digest: str) -> None:
        addr = (target["host"], int(target["port"]))
        header = {"action": "PUT_BLOCK", "txn_id": txn, "frame": target["frame"],
                  "sha256": digest, "size": len(data)}
        last: Optional[Exception] = None
        for attempt in range(self.retries + 1):
            try:
                resp, _ = self._request(addr, header, data)
                self._check(resp)
                return
            except (DFSConnectionError, DFSIntegrityError) as exc:
                last = exc
                self._bump("retries")
                time.sleep(0.1 * (attempt + 1))
        raise DFSError(f"No se pudo escribir el marco {target['frame']} "
                       f"en el nodo {target.get('node_id')}: {last}")

    # ------------------------------------------------------------------ get
    def get(self, remote_path: str, local_path: str,
            progress: Optional[ProgressFn] = None) -> dict:
        """Descarga: GET_FILE_PLAN -> GET_BLOCK por página (con failover) -> ensamblado."""
        B = self.block_size
        remote = normalize_path(remote_path)
        t0 = time.time()
        plan = self.get_file_plan(remote)
        size = int(plan["inode"]["size_bytes"])
        pages = sorted(plan["pages"], key=lambda p: p["page"])
        if len(pages) != -(-size // B):
            raise DFSError("Plan de archivo inconsistente (número de páginas)")

        if os.path.isdir(local_path):
            local_path = os.path.join(local_path, posixpath.basename(remote) or "root")
        tmp = local_path + ".part"       # solo se renombra si todo salió bien
        done = 0
        lock = threading.Lock()
        try:
            with open(tmp, "wb") as fh:
                fh.truncate(size)

                def download(page: dict) -> None:
                    nonlocal done
                    data = self._fetch_page(page, size)
                    with lock:
                        fh.seek(page["page"] * B)
                        fh.write(data)
                        done += 1
                        if progress:
                            progress(done, len(pages))

                self._parallel(download, pages)
            os.replace(tmp, local_path)
        except BaseException:
            try:
                os.remove(tmp)
            except OSError:
                pass
            raise
        if progress and not pages:
            progress(0, 0)
        return {"path": remote, "local": local_path, "size_bytes": size,
                "blocks": len(pages), "seconds": time.time() - t0}

    def _fetch_page(self, page: dict, file_size: int) -> bytes:
        """Lee una página probando cada ubicación (PTE) hasta obtener un bloque sano."""
        B = self.block_size
        expected_len = min(B, file_size - page["page"] * B)
        # Primera PTE con V=1; las marcadas inválidas quedan de último recurso.
        locations = sorted(page["locations"], key=lambda loc: 0 if loc.get("valid", True) else 1)
        errors = []
        for loc in locations:
            addr = (loc["host"], int(loc["port"]))
            try:
                resp, data = self._request(addr, {"action": "GET_BLOCK", "frame": loc["frame"]})
                self._check(resp)
                digest = hashlib.sha256(data).hexdigest()
                declared = resp.get("sha256")
                expected = page.get("sha256") or declared
                if len(data) != expected_len or digest != expected or (declared and digest != declared):
                    self._bump("corrupt_blocks")
                    raise DFSIntegrityError(
                        f"checksum SHA-256 inválido en marco {loc['frame']} (nodo {loc.get('node_id')})")
                if errors:
                    self._bump("failovers")          # se sirvió desde una réplica
                return data
            except DFSError as exc:
                errors.append(f"nodo {loc.get('node_id')}: {exc}")
        cls = DFSIntegrityError if errors and all("checksum" in e for e in errors) else DFSError
        raise cls(f"Página {page['page']} irrecuperable, todas las réplicas fallaron: "
                  + "; ".join(errors))
