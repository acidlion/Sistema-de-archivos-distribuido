"""common/config_loader.py — Integrante 4

Carga y valida config.json. Todos los módulos del proyecto (Coordinador,
DataNodes y Cliente) deben usar load_config() en lugar de leer el JSON a mano.

Orden de búsqueda del archivo:
    1. argumento `path` de load_config()
    2. variable de entorno DFS_CONFIG
    3. <raíz del proyecto>/config.json
    4. ./config.json
Si no existe ninguno se usan los valores por defecto (DEFAULTS).

Sobrescrituras rápidas por entorno (útiles al demostrar en varias PCs):
    DFS_COORDINATOR="192.168.1.10:5000"
    DFS_STANDBY="192.168.1.11:5001"
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
from typing import Any, Optional, Tuple

MB = 1024 * 1024
BLOCK_SIZE = MB                 # bloques exactos de 1 MB (2^20)
MIN_CAPACITY_MB = 50
MAX_CAPACITY_MB = 100

DEFAULTS: dict = {
    "block_size": BLOCK_SIZE,
    "replication_factor": 2,
    "heartbeat_interval": 3,
    "failure_timeout": 9,
    "coordinator": {"host": "127.0.0.1", "port": 5000},
    "standby": {"host": "127.0.0.1", "port": 5001},
    "datanode": {
        "host": "0.0.0.0",
        "advertise_host": "127.0.0.1",
        "port": 6001,
        "capacity_mb": 70,
        "storage_dir": "espacioCompartido",
    },
    "metadata": {"dir": "coordinator_data", "snapshot_interval": 60},
    "client": {"timeout": 10, "retries": 2, "parallel_transfers": 4},
}

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class ConfigError(ValueError):
    """config.json inexistente, ilegible o con valores fuera de rango."""


# ----------------------------------------------------------------- utilidades
def _deep_merge(base: dict, override: dict) -> dict:
    out = copy.deepcopy(base)
    for key, val in override.items():
        if isinstance(val, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], val)
        else:
            out[key] = copy.deepcopy(val)
    return out


def parse_addr(text: str) -> Tuple[str, int]:
    """'192.168.1.5:5000' -> ('192.168.1.5', 5000)."""
    host, sep, port = str(text).strip().rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise ConfigError(f"Dirección inválida '{text}' (use host:puerto)")
    return host, int(port)


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _need(cond: bool, msg: str) -> None:
    if not cond:
        raise ConfigError(msg)


def _check_port(value: Any, name: str) -> None:
    _need(_is_int(value) and 0 < value < 65536, f"{name}: puerto inválido ({value!r})")


def validate(cfg: dict) -> None:
    _need(cfg["block_size"] == BLOCK_SIZE,
          f"block_size debe ser exactamente {BLOCK_SIZE} bytes (1 MB), no {cfg['block_size']!r}")
    rf = cfg["replication_factor"]
    _need(_is_int(rf) and rf >= 1, f"replication_factor inválido ({rf!r})")

    hb, ft = cfg["heartbeat_interval"], cfg["failure_timeout"]
    _need(_is_num(hb) and hb > 0, f"heartbeat_interval inválido ({hb!r})")
    _need(_is_num(ft) and ft > hb, "failure_timeout debe ser mayor que heartbeat_interval")

    for sec in ("coordinator", "standby"):
        host = cfg[sec].get("host")
        _need(isinstance(host, str) and host, f"{sec}.host inválido")
        _check_port(cfg[sec].get("port"), f"{sec}.port")

    dn = cfg["datanode"]
    cap = dn.get("capacity_mb")
    _need(_is_int(cap) and MIN_CAPACITY_MB <= cap <= MAX_CAPACITY_MB,
          f"datanode.capacity_mb debe estar entre {MIN_CAPACITY_MB} y {MAX_CAPACITY_MB} MB (valor: {cap!r})")
    _check_port(dn.get("port"), "datanode.port")
    _need(isinstance(dn.get("storage_dir"), str) and dn["storage_dir"], "datanode.storage_dir inválido")

    cl = cfg["client"]
    _need(_is_num(cl.get("timeout")) and cl["timeout"] > 0, "client.timeout inválido")
    _need(_is_int(cl.get("retries")) and cl["retries"] >= 0, "client.retries inválido")
    _need(_is_int(cl.get("parallel_transfers")) and cl["parallel_transfers"] >= 1,
          "client.parallel_transfers inválido")


# --------------------------------------------------------------------- Config
class Config:
    """Envoltorio de solo lectura con accesos directos a los valores más usados."""

    def __init__(self, data: dict, source: Optional[Path] = None):
        self._data = data
        self.source = source

    # acceso tipo diccionario: cfg["datanode"]["capacity_mb"]
    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    @property
    def raw(self) -> dict:
        return copy.deepcopy(self._data)

    # accesos directos
    @property
    def block_size(self) -> int:
        return self._data["block_size"]

    @property
    def replication_factor(self) -> int:
        return self._data["replication_factor"]

    @property
    def heartbeat_interval(self) -> float:
        return self._data["heartbeat_interval"]

    @property
    def failure_timeout(self) -> float:
        return self._data["failure_timeout"]

    @property
    def coordinator_addr(self) -> Tuple[str, int]:
        c = self._data["coordinator"]
        return c["host"], c["port"]

    @property
    def standby_addr(self) -> Tuple[str, int]:
        c = self._data["standby"]
        return c["host"], c["port"]

    @property
    def capacity_mb(self) -> int:
        return self._data["datanode"]["capacity_mb"]

    @property
    def capacity_bytes(self) -> int:
        return self.capacity_mb * MB

    @property
    def storage_dir(self) -> str:
        return self._data["datanode"]["storage_dir"]

    @property
    def client_timeout(self) -> float:
        return self._data["client"]["timeout"]

    @property
    def client_retries(self) -> int:
        return self._data["client"]["retries"]

    @property
    def parallel_transfers(self) -> int:
        return self._data["client"]["parallel_transfers"]

    def __repr__(self) -> str:
        return f"Config(source={str(self.source) if self.source else 'DEFAULTS'})"


def find_config(path: Optional[str] = None) -> Optional[Path]:
    if path:
        p = Path(path).expanduser()
        if not p.is_file():
            raise ConfigError(f"No existe el archivo de configuración: {p}")
        return p
    candidates = []
    if os.environ.get("DFS_CONFIG"):
        candidates.append(Path(os.environ["DFS_CONFIG"]).expanduser())
    candidates += [PROJECT_ROOT / "config.json", Path.cwd() / "config.json"]
    for c in candidates:
        if c.is_file():
            return c
    return None


def load_config(path: Optional[str] = None) -> Config:
    src = find_config(path)
    data = copy.deepcopy(DEFAULTS)
    if src is not None:
        try:
            with open(src, "r", encoding="utf-8") as fh:
                user = json.load(fh)
        except (OSError, json.JSONDecodeError) as exc:
            raise ConfigError(f"No se pudo leer {src}: {exc}") from exc
        if not isinstance(user, dict):
            raise ConfigError(f"{src}: el JSON raíz debe ser un objeto")
        data = _deep_merge(data, user)

    for env, sec in (("DFS_COORDINATOR", "coordinator"), ("DFS_STANDBY", "standby")):
        if os.environ.get(env):
            host, port = parse_addr(os.environ[env])
            data[sec] = {"host": host, "port": port}

    validate(data)
    return Config(data, src)
