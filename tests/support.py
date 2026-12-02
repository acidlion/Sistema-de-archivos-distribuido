"""Utilidades compartidas por las pruebas del cliente (Integrante 4)."""
import hashlib
import os

from client.api import DFSClient
from common.config_loader import load_config

B = 1024 * 1024


def make_client(cluster, standby=False) -> DFSClient:
    return DFSClient(load_config(), coordinator=cluster.addr, standby=standby)


def make_file(directory: str, name: str, size: int) -> str:
    path = os.path.join(directory, name)
    with open(path, "wb") as fh:
        fh.write(os.urandom(size))
    return path


def sha_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()
