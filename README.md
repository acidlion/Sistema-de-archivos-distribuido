# Sistema de Archivos Distribuido Tolerante a Fallas (DFS)

Proyecto Final de **Sistemas Operativos II** implementado en Python utilizando únicamente la biblioteca estándar (`socket`, `struct`, `threading`, `hashlib`, `bytearray`, `tkinter`).

El sistema permite almacenar y administrar archivos grandes aprovechando el espacio en disco de $n$ computadoras ($n > 1$), fragmentando los archivos en bloques exactos de **1 MB** ($1\,048\,576\text{ bytes}$) gestionados mediante paginación global, entradas de tabla de páginas (PTE) a nivel de bits, permisos globales estilo UNIX (`rwx`), replicación automática, elección dinámica de líder y persistencia transaccional.

---

## 1. Arquitectura General: Nodos Simétricos y Elección Bully

Para evitar puntos únicos de falla —garantizando que **cualquier equipo conectado (incluso el último sobreviviente) pueda asumir el rol de servidor Coordinador**—, cada nodo del clúster se ejecuta de forma simétrica mediante `node.py`:

* **Coordinador Candidato / Líder (`coordinator/server.py`):**
  * **Líder activo:** Administra la tabla de i-nodos, el árbol de directorios, la tabla global de marcos físicos, el bitmap de espacio libre, los cerrojos de concurrencia (`ReadWriteLock` por i-nodo + `RLock` global) y la re-replicación ante caídas.
  * **Candidatos sincronizados:** Reciben en orden estricto FIFO todas las transacciones del *Write-Ahead Log* (WAL) y *snapshots* periódicos (`SYNC_META`). Si un nodo se une tarde (`--seed`), descarga un *snapshot* completo al instante (`REGISTER_PEER` / `REQUEST_SYNC`).
  * **Elección dinámica de líder (Algoritmo Bully):** Cada candidato supervisa al líder mediante `PING`. Si el líder cae, los sobrevivientes ejecutan elección por prioridad (`node_id`); el ganador (incluso si solo queda 1 equipo conectado) se promueve a líder, anuncia `COORDINATOR` al resto y continúa operando sin interrumpir el servicio.
* **Agente de Almacenamiento / DataNode (`datanode/agent.py` y `datanode/storage.py`):**
  * Administra el directorio local `espacioCompartido` respetando una cuota configurable entre **50 y 100 MB** por nodo.
  * Almacena cada bloque de 1 MB como un archivo individual (`blk_00000.bin`) con escritura atómica (`fsync` + `os.replace`) y verificación de integridad **SHA-256**.
  * Envía latidos (*heartbeats*) periódicos y ejecuta copias directas nodo-a-nodo (`REPLICATE_BLOCK`) para auto-reparar bloques sub-replicados.
* **Cliente CLI y GUI (`client/api.py`, `client/cli.py`, `client/gui.py`):**
  * Descubrimiento dinámico de pares (`peers`) y seguimiento automático de redirecciones (`REDIRECT`).
  * Transferencias paralelas de bloques, validación SHA-256 por bloque, *failover* transparente a réplicas sanas y escritura atómica (`ALLOCATE_WRITE` $\rightarrow$ `PUT_BLOCK` $\rightarrow$ `COMMIT_WRITE` con recolección de basura para reservas inconclusas).

---

## 2. Paginación y Traducción Virtual a Física (MMU Distribuida)

La capacidad total del sistema distribuido es la suma en MB de las carpetas `espacioCompartido` de los nodos registrados (1 marco físico = 1 MB). Cada archivo mantiene su propia tabla de páginas donde cada página lógica apunta a una lista de **PTEs empaquetadas en un entero** (una por réplica en nodos distintos):

$$
\text{PTE} = (\text{num\_marco} \mathbin{\texttt{<<}} 5) \mathbin{\texttt{|}} \text{bits\_control}
$$

| Bit | Máscara | Nombre | Función en el DFS |
| :---: | :---: | :--- | :--- |
| **0** | `0x01` | **V** (Válida) | `1` si el bloque reside en un nodo activo y sano; `0` si el nodo cayó o el bloque está corrupto (*Page Fault* $\rightarrow$ *failover* a réplica). |
| **1** | `0x02` | **M** (Modificada) | Indica bloque modificado o pendiente de sincronización. |
| **2** | `0x04` | **R** (Referenciada) | Se activa al consultar/leer la página del archivo. |
| **3** | `0x08` | **L** (Lectura) | Sincronizado con el permiso global `r` (`chmod`). Si es `0`, deniega lectura (`EACCES`). |
| **4** | `0x10` | **E** (Escritura) | Sincronizado con el permiso global `w` (`chmod`). Si es `0`, protege contra sobrescritura y borrado (`EACCES`). |

Dado un desplazamiento virtual $D$ y un tamaño de bloque $B = 2^{20}$ bytes:

$$
\text{Página lógica} = \left\lfloor \frac{D}{2^{20}} \right\rfloor
$$

$$
\text{Offset interno} = D \bmod 2^{20}
$$

---

## 3. Estructura del Proyecto

```text
dfs_project/
├── config.json                      # Parámetros globales (1 MB, replicación 2, timeouts, puertos)
├── node.py                          # Lanzador unificado de nodo simétrico (Coordinador + DataNode)
├── common/
│   ├── config_loader.py             # Carga, validación y overrides por entorno de config.json
│   ├── protocol.py                  # Protocolo TCP binario: [4B len][JSON UTF-8][Payload crudo]
│   └── mmu_bits.py                  # Empaquetado PTE (V/M/R/L/E), traducción 2 saltos y BIN/DEC/HEX
├── coordinator/
│   ├── locks.py                     # ReadWriteLock por i-nodo (prioridad escritores) + RLock global
│   ├── server.py                    # Servidor TCP multihilo, Bully, WAL/Snapshots, GC y comandos FS
│   ├── monitor.py                   # Vigilancia de heartbeats y detección de nodos caídos
│   └── metadata/
│       ├── block_table.py           # Tabla global de marcos, bitmap a nivel de bit y modo degradado
│       ├── inodes.py                # Árbol de directorios, i-nodos, permisos rwx y stat
│       └── wal.py                   # Write-Ahead Log síncrono y snapshots atómicos
├── datanode/
│   ├── storage.py                   # Cuota espacioCompartido (50-100 MB), bloques 1 MB y SHA-256
│   └── agent.py                     # Servidor TCP de bloques, REPLICATE_BLOCK y heartbeats
├── client/
│   ├── api.py                       # Cliente concurrente con failover y autodescubrimiento de pares
│   ├── cli.py                       # Shell interactiva estilo Linux
│   └── gui.py                       # Interfaz gráfica en Tkinter (explorador, mapa, inspector, consola)
└── tests/                           # 52 pruebas automatizadas (unitarias, mock y clúster real)
```

---

## 4. Cómo Ejecutar el Sistema

### Opción A: Clúster en varias computadoras (Red LAN / Hotspot)

1. Conectar todos los equipos a la misma red local (sin aislamiento de clientes) y permitir en el Firewall los puertos TCP **5000** y **6001**.
2. En cada equipo, iniciar su nodo simétrico indicando un `node-id` ordenable, su capacidad en MB (`50`–`100`) y su IP local:

   * **PC 1** (`192.168.1.10` — inicia el clúster):
     ```bash
     python -m node --node-id nodo_1 --capacity 70 --advertise-host 192.168.1.10
     ```
   * **PC 2** (`192.168.1.11` — se une al clúster):
     ```bash
     python -m node --node-id nodo_2 --capacity 60 --advertise-host 192.168.1.11 --seed 192.168.1.10:5000
     ```
   * **PC 3** (`192.168.1.12` — se une al clúster):
     ```bash
     python -m node --node-id nodo_3 --capacity 80 --advertise-host 192.168.1.12 --seed 192.168.1.10:5000
     ```

3. Abrir la **Interfaz Gráfica (GUI)** o la **Consola (CLI)** en uno o en todos los equipos conectados simultáneamente:
   ```bash
   python -m client.gui --coordinator 127.0.0.1:5000
   # o en modo consola:
   python -m client.cli --coordinator 127.0.0.1:5000
   ```

### Opción B: Simulación multi-nodo en una sola PC (localhost)

Ejecutar cada nodo en una terminal distinta con puertos y directorios separados:

```bash
# Terminal 1
python -m node --node-id nodo_1 --capacity 70 --coord-port 5001 --data-port 6001 --storage-dir nodo1/espacioCompartido

# Terminal 2
python -m node --node-id nodo_2 --capacity 70 --coord-port 5002 --data-port 6002 --storage-dir nodo2/espacioCompartido --seed 127.0.0.1:5001

# Terminal 3
python -m node --node-id nodo_3 --capacity 70 --coord-port 5003 --data-port 6003 --storage-dir nodo3/espacioCompartido --seed 127.0.0.1:5001

# Terminal 4 (GUI)
python -m client.gui --coordinator 127.0.0.1:5001
```

---

## 5. Comandos Soportados (CLI y Consola de la GUI)

| Comando | Descripción |
| :--- | :--- |
| `ls [-l] [ruta]` | Lista el contenido de un directorio (`-l` muestra permisos `rwx`, `inode_id`, bloques y bytes). |
| `mkdir <ruta>` | Crea un directorio en el árbol del sistema. |
| `rm <ruta>` | Elimina un archivo o directorio vacío (libera marcos y borra bloques `.bin` en los DataNodes). |
| `chmod <rwx> <ruta>` | Actualiza permisos globales (ej. `chmod r-- /tesis.pdf`) y sincroniza los bits `L` y `E` en las PTEs. |
| `put <local> [remota]` | Fragmenta un archivo en bloques de 1 MB y los sube con replicación atómica. |
| `get <remota> [local]` | Descarga un archivo ensamblando sus bloques y verificando SHA-256 (con *failover* automático). |
| `stat <ruta> [offset]` | Muestra el i-nodo, la tabla de páginas (PTEs en hex y bits `V M R L E`) y la traducción de `offset` en **BIN / DEC / HEX**. |
| `df` / `nodes` | Muestra capacidad total, usada y estado (`ACTIVO` / `CAIDO`) de cada nodo conectado. |
| `blocks` | Visualiza el mapa de la tabla global de marcos (`FREE`, `PRIMARY`, `REPLICA`, `DOWN`). |

---

## 6. Ejecución de Pruebas Automatizadas

Desde la raíz del proyecto, ejecutar la suite completa (52 pruebas: MMU bit a bit, almacenamiento y cuotas, concurrencia, clúster simulado, integración real y elección de líder Bully):

```bash
python -m unittest discover -s tests -t . -v
```

Para ejecutar la prueba de estrés concurrente (4 clientes subiendo y descargando archivos $>15\text{ MB}$ en paralelo) contra un clúster real activo:

```powershell
# Windows PowerShell
$env:DFS_REAL=1; python -m unittest tests.test_concurrency -v
Remove-Item Env:DFS_REAL
```

```bash
# Linux / macOS
DFS_REAL=1 python -m unittest tests.test_concurrency -v
```
