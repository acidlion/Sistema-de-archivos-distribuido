"""tests/mock_cluster.py — Integrante 4

Coordinador y DataNodes SIMULADOS (en memoria, sobre sockets reales en
127.0.0.1) que cumplen el contrato descrito en client/api.py. Permiten probar
el cliente sin depender de los módulos de los demás integrantes.

Ganchos de prueba:
    node.stop()                  -> el nodo "se cae" (conexión rechazada)
    node.corrupt(frame)          -> corrompe un bloque guardado (hash no coincide)
    coordinator.invalid_nodes    -> ids de nodo con V=0 en el plan de lectura
    node.gets                    -> cuántos GET_BLOCK recibió
"""
from __future__ import annotations

import hashlib
import itertools
import posixpath
import socketserver
import threading

from client.api import recv_msg, send_msg

FRAMES_PER_NODE = 100


class _Handler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            header, payload = recv_msg(self.request)
            resp, data = self.server.owner.handle(header, payload)
            send_msg(self.request, resp, data)
        except Exception:  # noqa: BLE001 - un cliente roto no debe tumbar el mock
            pass


class _Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def _start(owner):
    srv = _Server(("127.0.0.1", 0), _Handler)
    srv.owner = owner
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def _err(msg, code):
    return {"status": "ERROR", "error": msg, "error_code": code}, b""


class MockDataNode:
    def __init__(self, node_id: int):
        self.node_id = node_id
        self.frame_start = (node_id - 1) * FRAMES_PER_NODE
        self.store = {}              # marco -> (bytes, sha256 declarado)
        self.gets = 0
        self.up = True
        self.srv = _start(self)
        self.port = self.srv.server_address[1]

    def handle(self, h, payload):
        if h["action"] == "PUT_BLOCK":
            if hashlib.sha256(payload).hexdigest() != h["sha256"]:
                return _err("hash inválido en tránsito", "EIO")
            self.store[h["frame"]] = (payload, h["sha256"])
            return {"status": "OK"}, b""
        if h["action"] == "GET_BLOCK":
            self.gets += 1
            if h["frame"] not in self.store:
                return _err("bloque inexistente", "ENOENT")
            data, sha = self.store[h["frame"]]
            return {"status": "OK", "sha256": sha, "size": len(data)}, data
        return _err("acción desconocida", "EINVAL")

    def corrupt(self, frame: int):
        data, sha = self.store[frame]
        if data:
            ba = bytearray(data)
            ba[0] ^= 0xFF
            self.store[frame] = (bytes(ba), sha)

    def stop(self):
        if self.up:
            self.up = False
            self.srv.shutdown()
            self.srv.server_close()


class MockCoordinator:
    def __init__(self, nodes):
        self.nodes = nodes
        self.lock = threading.Lock()
        self.files = {}                         # ruta -> {size, perms, pages}
        self.dirs = {"/": "rwx"}
        self.txns = {}
        self.invalid_nodes = set()
        self._txn = itertools.count(1)
        self._rr = itertools.count(0)
        self._next_frame = {n.node_id: n.frame_start for n in nodes}
        self.srv = _start(self)
        self.addr = ("127.0.0.1", self.srv.server_address[1])

    # --------------------------------------------------------------- utilidades
    def node_of(self, frame):
        return self.nodes[frame // FRAMES_PER_NODE]

    def _target(self, node):
        frame = self._next_frame[node.node_id]
        self._next_frame[node.node_id] += 1
        return {"frame": frame, "node_id": node.node_id, "host": "127.0.0.1", "port": node.port}

    def _loc(self, frame):
        n = self.node_of(frame)
        return {"frame": frame, "node_id": n.node_id, "host": "127.0.0.1", "port": n.port,
                "valid": n.node_id not in self.invalid_nodes}

    # ---------------------------------------------------------------- despacho
    def handle(self, h, payload):
        with self.lock:
            return getattr(self, "_" + h["action"].lower(), self._unknown)(h)

    def _unknown(self, h):
        return _err("acción desconocida", "EINVAL")

    def _allocate_write(self, h):
        path = h["path"]
        if path in self.files and "w" not in self.files[path]["perms"]:
            return _err(f"{path}: permiso de escritura denegado", "EACCES")
        if posixpath.dirname(path) not in self.dirs:
            return _err("directorio padre inexistente", "ENOENT")
        plan = []
        for page in range(h["num_blocks"]):
            i = next(self._rr)
            primary = self.nodes[i % len(self.nodes)]
            replica = self.nodes[(i + 1) % len(self.nodes)]
            plan.append({"page": page, "targets": [self._target(primary), self._target(replica)]})
        txn = f"t{next(self._txn)}"
        self.txns[txn] = {"path": path, "size": h["size_bytes"], "n": h["num_blocks"]}
        return {"status": "OK", "txn_id": txn, "plan": plan}, b""

    def _commit_write(self, h):
        t = self.txns.pop(h["txn_id"], None)
        if t is None or len(h["blocks"]) != t["n"]:
            return _err("transacción inválida", "EINVAL")
        self.files[t["path"]] = {"size": t["size"], "perms": "rw-",
                                 "pages": sorted(h["blocks"], key=lambda b: b["page"])}
        return {"status": "OK"}, b""

    def _get_file_plan(self, h):
        f = self.files.get(h["path"])
        if f is None:
            return _err("no existe", "ENOENT")
        if "r" not in f["perms"]:
            return _err(f"{h['path']}: permiso de lectura denegado", "EACCES")
        pages = [{"page": b["page"], "sha256": b["sha256"], "size": b["size"],
                  "locations": [self._loc(fr) for fr in b["frames"]]} for b in f["pages"]]
        return {"status": "OK", "inode": {"size_bytes": f["size"], "perms": f["perms"]},
                "pages": pages}, b""

    def _fs_cmd(self, h):
        cmd, args = h["cmd"], h["args"]
        if cmd == "mkdir":
            if args[0] in self.dirs or args[0] in self.files:
                return _err("ya existe", "EEXIST")
            self.dirs[args[0]] = "rwx"
        elif cmd == "rm":
            if args[0] in self.files:
                del self.files[args[0]]
            elif args[0] in self.dirs and args[0] != "/":
                del self.dirs[args[0]]
            else:
                return _err("no existe", "ENOENT")
        elif cmd == "chmod":
            if args[1] in self.files:
                self.files[args[1]]["perms"] = args[0]
            elif args[1] in self.dirs:
                self.dirs[args[1]] = args[0]
            else:
                return _err("no existe", "ENOENT")
        elif cmd == "ls":
            path = args[-1]
            entries = [{"name": posixpath.basename(p), "type": "DIR", "size": 0, "perms": perms,
                        "blocks": 0, "inode_id": i}
                       for i, (p, perms) in enumerate(self.dirs.items(), 1)
                       if p != "/" and posixpath.dirname(p) == path]
            entries += [{"name": posixpath.basename(p), "type": "FILE", "size": f["size"],
                         "perms": f["perms"], "blocks": len(f["pages"]), "inode_id": 100 + i}
                        for i, (p, f) in enumerate(self.files.items())
                        if posixpath.dirname(p) == path]
            return {"status": "OK", "data": {"entries": entries}}, b""
        elif cmd in ("nodes", "df"):
            nodes = [{"node_id": n.node_id, "host": "127.0.0.1", "port": n.port, "capacity_mb": 70,
                      "used_mb": len(n.store), "state": "ACTIVO" if n.up else "CAIDO",
                      "frame_start": n.frame_start, "frame_end": n.frame_start + FRAMES_PER_NODE - 1}
                     for n in self.nodes]
            return {"status": "OK", "data": {"nodes": nodes}}, b""
        elif cmd == "blocks":
            used = {}
            for p, f in self.files.items():
                for b in f["pages"]:
                    for k, fr in enumerate(b["frames"]):
                        used[fr] = (p, b["page"], "PRIMARY" if k == 0 else "REPLICA")
            frames = []
            for n in self.nodes:
                for fr in range(n.frame_start, n.frame_start + FRAMES_PER_NODE):
                    path, page, state = used.get(fr, (None, None, "FREE"))
                    entry = {"frame": fr, "node_id": n.node_id,
                             "state": "DOWN" if not n.up else state}
                    if path:
                        entry.update(path=path, page=page)
                    frames.append(entry)
            return {"status": "OK", "data": {"frames": frames}}, b""
        elif cmd == "stat":
            return {"status": "OK", "output": f"stat {args[0]} (simulado)"}, b""
        else:
            return _err(f"comando desconocido: {cmd}", "EINVAL")
        return {"status": "OK"}, b""

    def stop(self):
        self.srv.shutdown()
        self.srv.server_close()


class MockCluster:
    def __init__(self, n_nodes: int = 3):
        self.nodes = [MockDataNode(i + 1) for i in range(n_nodes)]
        self.coord = MockCoordinator(self.nodes)

    @property
    def addr(self):
        return self.coord.addr

    def close(self):
        for n in self.nodes:
            n.stop()
        self.coord.stop()
