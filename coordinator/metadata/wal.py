"""
Persistencia Síncrona mediante Write-Ahead Log (WAL) + Snapshots
y replicación hacia el Coordinador Standby.
Implementa los contratos exactos invocados por coordinator/server.py.
"""

import json
import os
import time


class WriteAheadLog:
    def __init__(
        self,
        storage_dir: str = "coordinator_data",
        snapshot_interval: int = 25,
    ):
        self.storage_dir = storage_dir
        self.snapshot_interval = snapshot_interval
        os.makedirs(self.storage_dir, exist_ok=True)

        self.wal_path = os.path.join(self.storage_dir, "metadata.wal")
        self.snapshot_path = os.path.join(self.storage_dir, "snapshot.json")
        self.seq: int = 0
        self.ops_since_snapshot: int = 0

        # Recuperar el último número de secuencia si ya existe un WAL o snapshot
        recovery = self.load_recovery()
        if recovery:
            self.seq = recovery.get("last_seq", 0)

    def append(self, op: str, payload: dict) -> dict:
        """
        Escribe de forma síncrona (flush + fsync) una entrada en el WAL
        y retorna la entrada estructurada lista para replicarse al Standby.
        """
        self.seq += 1
        entry = {
            "seq": self.seq,
            "timestamp": time.time(),
            "op": op,
            "payload": payload,
        }
        line = json.dumps(entry, ensure_ascii=False) + "\n"
        with open(self.wal_path, "a", encoding="utf-8") as f:
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

        self.ops_since_snapshot += 1
        return entry

    def save_snapshot(self, block_table_state: dict, inodes_state: dict) -> dict:
        """
        Guarda un snapshot atómico completo en disco y trunca el archivo WAL.
        """
        snapshot = {
            "last_seq": self.seq,
            "timestamp": time.time(),
            "block_table": block_table_state,
            "inodes": inodes_state,
        }
        tmp_path = self.snapshot_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(snapshot, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())

        os.replace(tmp_path, self.snapshot_path)

        # Truncar el WAL tras consolidar el snapshot
        with open(self.wal_path, "w", encoding="utf-8") as f:
            f.flush()
            os.fsync(f.fileno())

        self.ops_since_snapshot = 0
        return snapshot

    def load_recovery(self) -> dict | None:
        """
        Lee el último snapshot y todas las entradas posteriores del WAL
        para reconstruir el estado íntegro del Coordinador tras un reinicio.
        """
        snapshot = None
        if os.path.exists(self.snapshot_path):
            try:
                with open(self.snapshot_path, "r", encoding="utf-8") as f:
                    snapshot = json.load(f)
            except (json.JSONDecodeError, OSError):
                snapshot = None

        last_seq = snapshot.get("last_seq", 0) if snapshot else 0
        pending_entries: list[dict] = []

        if os.path.exists(self.wal_path):
            with open(self.wal_path, "r", encoding="utf-8") as f:
                for raw_line in f:
                    line = raw_line.strip()
                    if not line:
                        continue
                    try:
                        entry = json.loads(line)
                        if entry.get("seq", 0) > last_seq:
                            pending_entries.append(entry)
                            last_seq = entry["seq"]
                    except json.JSONDecodeError:
                        # Ignorar línea truncada por corte de energía abrupto
                        continue

        if snapshot is None and not pending_entries:
            return None

        return {
            "last_seq": last_seq,
            "snapshot": snapshot,
            "entries": pending_entries,
        }

    def apply_replica_sync(
        self, entry: dict | None = None, snapshot: dict | None = None
    ) -> None:
        """
        Aplica en el Coordinador Standby una entrada WAL o un snapshot completo
        recibidos mediante la acción de red SYNC_META.
        """
        if snapshot is not None:
            tmp_path = self.snapshot_path + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, indent=2, ensure_ascii=False)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.snapshot_path)

            with open(self.wal_path, "w", encoding="utf-8") as f:
                f.flush()
                os.fsync(f.fileno())

            self.seq = snapshot.get("last_seq", self.seq)
            self.ops_since_snapshot = 0

        if entry is not None:
            entry_seq = entry.get("seq", self.seq + 1)
            if entry_seq > self.seq:
                self.seq = entry_seq
            line = json.dumps(entry, ensure_ascii=False) + "\n"
            with open(self.wal_path, "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
            self.ops_since_snapshot += 1
