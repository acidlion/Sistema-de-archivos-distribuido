# Integrante 4 — Cliente, GUI, Configuración y Pruebas

## Entregables
| Archivo | Contenido |
|---|---|
| `config.json` | Bloque 1 MB, replicación 2, heartbeat 3 s, timeout 9 s, puertos, capacidad 50-100 MB por nodo |
| `common/config_loader.py` | `load_config()` con validación, mezcla con valores por defecto y override por entorno |
| `client/api.py` | `DFSClient`: put/get con failover, SHA-256 por bloque, escritura atómica, comandos FS |
| `client/cli.py` | Shell estilo Linux (interactiva o comando único) |
| `client/gui.py` | Tkinter: explorador, monitor de nodos, mapa de marcos, inspector, consola |
| `tests/` | 31 pruebas (unittest) contra un clúster simulado |

## Cómo ejecutar (desde la raíz `dfs_project/`)
```
python -m client.cli                         # consola interactiva
python -m client.cli ls -l /                 # comando único
python -m client.cli --coordinator 192.168.1.10:5000 df
python -m client.gui                         # interfaz gráfica

python -m unittest discover -s tests -t . -v # pruebas con clúster simulado
DFS_REAL=1 python -m unittest tests.test_concurrency -v   # estrés contra el clúster real
```
En Windows PowerShell: `$env:DFS_REAL=1; python -m unittest tests.test_concurrency -v`

## Contrato que necesito de los demás (ver docstring de `client/api.py`)
* **Integrante 2 (`protocol.py`)**: `send_msg(sock, header: dict, payload: bytes = b"")` y
  `recv_msg(sock) -> (dict, bytes)`. El header JSON lleva `payload_size`. Si no existen,
  el cliente usa una implementación equivalente con el mismo formato.
* **Integrante 2 (`server.py`)**: respuestas `{"status": "OK"|"ERROR", "error", "error_code"}`
  (códigos EACCES, ENOENT, EEXIST, ENOSPC, EIO) y los campos de `ALLOCATE_WRITE`,
  `COMMIT_WRITE`, `GET_FILE_PLAN`, `FS_CMD`.
* **Integrante 1 / 2 (`FS_CMD`)**: además de `output` (texto), devolver `data` estructurado en
  `ls` (`entries`), `nodes`/`df` (`nodes`) y `blocks` (`frames`). La GUI depende de esos campos.
* **Integrante 3 (`agent.py`)**: `PUT_BLOCK {txn_id, frame, sha256, size}` y
  `GET_BLOCK {frame}` -> `{sha256, size}` + payload. El DataNode valida el hash al guardar.
