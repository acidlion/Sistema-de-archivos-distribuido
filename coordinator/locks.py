"""
coordinator/locks.py
Primitivas de sincronización y control de concurrencia para el Coordinador:
  - ReadWriteLock por i-nodo: múltiples lectores concurrentes, escritura exclusiva
    con prevención de inanición de escritores.
  - LockManager centralizado: administra el Mutex global y la tabla de locks por
    archivo respetando una jerarquía estricta para evitar deadlocks.
"""

import threading
from contextlib import contextmanager
from typing import Dict, Iterator


class ReadWriteLock:
    """
    Cerrojo de Lectura/Escritura (RWLock) con prioridad a escritores.
    - Varios hilos pueden mantener el lock en modo lectura simultáneamente
      siempre que no haya un escritor activo ni escritores en espera.
    - Un escritor obtiene acceso exclusivo cuando todos los lectores activos salen.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._active_readers: int = 0
        self._active_writers: int = 0
        self._waiting_writers: int = 0

    def acquire_read(self) -> None:
        with self._cond:
            while self._active_writers > 0 or self._waiting_writers > 0:
                self._cond.wait()
            self._active_readers += 1

    def release_read(self) -> None:
        with self._cond:
            if self._active_readers <= 0:
                raise RuntimeError("Intento de liberar un read-lock no adquirido")
            self._active_readers -= 1
            if self._active_readers == 0:
                self._cond.notify_all()

    def acquire_write(self) -> None:
        with self._cond:
            self._waiting_writers += 1
            try:
                while self._active_readers > 0 or self._active_writers > 0:
                    self._cond.wait()
                self._active_writers = 1
            finally:
                self._waiting_writers -= 1

    def release_write(self) -> None:
        with self._cond:
            if self._active_writers != 1:
                raise RuntimeError("Intento de liberar un write-lock no adquirido")
            self._active_writers = 0
            self._cond.notify_all()

    @contextmanager
    def read(self) -> Iterator[None]:
        self.acquire_read()
        try:
            yield
        finally:
            self.release_read()

    @contextmanager
    def write(self) -> Iterator[None]:
        self.acquire_write()
        try:
            yield
        finally:
            self.release_write()


class LockManager:
    """
    Administrador central de concurrencia del Coordinador.

    REGLA ESTRICTA DE ORDENAMIENTO (Prevención de Deadlocks):
      Si una operación requiere ambos cerrojos, SIEMPRE debe adquirir primero
      `global_lock()` y después `read_inode(id)` o `write_inode(id)`.
      Nunca se debe adquirir `global_lock()` dentro de un bloqueo de i-nodo.
    """

    def __init__(self) -> None:
        self._global_mutex = threading.RLock()
        self._table_guard = threading.Lock()
        self._inode_locks: Dict[int, ReadWriteLock] = {}

    def _get_or_create_inode_lock(self, inode_id: int) -> ReadWriteLock:
        with self._table_guard:
            rw_lock = self._inode_locks.get(inode_id)
            if rw_lock is None:
                rw_lock = ReadWriteLock()
                self._inode_locks[inode_id] = rw_lock
            return rw_lock

    @contextmanager
    def global_lock(self) -> Iterator[None]:
        """
        Bloqueo exclusivo para operaciones sobre estructuras globales:
        Tabla Global de Bloques, bitmap de espacio libre, registro de DataNodes
        y modificaciones estructurales del árbol de directorios.
        """
        self._global_mutex.acquire()
        try:
            yield
        finally:
            self._global_mutex.release()

    @contextmanager
    def read_inode(self, inode_id: int) -> Iterator[None]:
        """Bloqueo compartido de lectura sobre un i-nodo específico (ej. get, stat)."""
        rw_lock = self._get_or_create_inode_lock(inode_id)
        with rw_lock.read():
            yield

    @contextmanager
    def write_inode(self, inode_id: int) -> Iterator[None]:
        """Bloqueo exclusivo de escritura sobre un i-nodo específico (ej. put, chmod, rm)."""
        rw_lock = self._get_or_create_inode_lock(inode_id)
        with rw_lock.write():
            yield

    def remove_inode_lock(self, inode_id: int) -> None:
        """Limpia la entrada del diccionario cuando un i-nodo es eliminado."""
        with self._table_guard:
            self._inode_locks.pop(inode_id, None)
