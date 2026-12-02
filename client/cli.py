"""
Intérprete de comandos estilo Linux. Se usa de tres formas:

    python -m client.cli                      # consola interactiva (dfs> )
    python -m client.cli ls -l /              # comando único
    python -m client.cli --coordinator 192.168.1.10:5000 df

La clase Shell también es el motor de la consola embebida de la GUI.
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import argparse
import posixpath
import re
import shlex
from collections import namedtuple
from typing import Callable, List, Optional

from client.api import DFSClient, DFSError, normalize_path
from common.config_loader import ConfigError, load_config, parse_addr

Result = namedtuple("Result", "ok text")
PERMS_RE = re.compile(r"^[r-][w-][x-]$")

HELP = """Comandos disponibles:
  ls [-l] [ruta]              Lista un directorio (-l: permisos, tamaño, bloques, inode)
  mkdir <ruta>                Crea un directorio
  rm <ruta>                   Elimina un archivo o un directorio vacío
  chmod <rwx> <ruta>          Cambia permisos globales (ej. chmod r-- /tesis.pdf)
  put <local> [ruta_remota]   Sube un archivo (bloques de 1 MB + réplicas)
  get <remota> [ruta_local]   Descarga un archivo verificando SHA-256 por bloque
  stat <ruta> [offset]        Inodo, tabla de páginas y traducción virtual->física
  df                          Capacidad total y usada del clúster
  nodes                       Estado de cada DataNode (ACTIVO / CAIDO)
  blocks                      Resumen de la tabla global de marcos
  clear | help | exit
Las rutas son absolutas desde la raíz '/'. El offset acepta decimal o 0x..."""


class UsageError(Exception):
    pass


# --------------------------------------------------------------- formateo
def human(n) -> str:
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} B" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return ""


def split_line(line: str) -> List[str]:
    """shlex que respeta rutas de Windows (C:\\Users\\...)."""
    if os.name == "nt":
        parts = shlex.split(line, posix=False)
        return [p[1:-1] if len(p) >= 2 and p[0] == p[-1] and p[0] in "\"'" else p for p in parts]
    return shlex.split(line)


def _perm_str(entry: dict) -> str:
    perms = str(entry.get("perms", "---"))[-3:].ljust(3, "-")
    return ("d" if entry.get("type") == "DIR" else "-") + perms


def render_ls(resp: dict, long: bool) -> str:
    if resp.get("output"):
        return resp["output"]
    entries = (resp.get("data") or {}).get("entries", [])
    entries = sorted(entries, key=lambda e: (e.get("type") != "DIR", e.get("name", "")))
    names = [e["name"] + ("/" if e.get("type") == "DIR" else "") for e in entries]
    if not long:
        return "  ".join(names)
    lines = [f"{'perm':<4}  {'inode':>5} {'bloques':>7} {'bytes':>12}  nombre"]
    for e, name in zip(entries, names):
        lines.append(f"{_perm_str(e):<4}  {e.get('inode_id', '?'):>5} {e.get('blocks', 0):>7} "
                     f"{e.get('size', 0):>12}  {name}")
    lines.append(f"total {len(entries)}")
    return "\n".join(lines)


def render_nodes(resp: dict) -> str:
    if resp.get("output"):
        return resp["output"]
    nodes = (resp.get("data") or {}).get("nodes", [])
    if not nodes:
        return "No hay DataNodes registrados."
    lines = [f"{'ID':>3}  {'Dirección':<22} {'Marcos':<11} {'Capacidad':>10} {'Usado':>9}  Estado"]
    cap = used = 0.0
    for n in nodes:
        cap += n.get("capacity_mb", 0)
        used += n.get("used_mb", 0)
        rng = (f"{n['frame_start']}..{n['frame_end']}"
               if "frame_start" in n and "frame_end" in n else "-")
        lines.append(f"{n.get('node_id', '?'):>3}  {n.get('host', '?')}:{n.get('port', '?'):<14} {rng:<11} "
                     f"{n.get('capacity_mb', 0):>7} MB {n.get('used_mb', 0):>6} MB  {n.get('state', '?')}")
    lines.append(f"Total: {cap:.0f} MB | usado {used:.0f} MB | libre {cap - used:.0f} MB "
                 f"({(100 * used / cap) if cap else 0:.1f}% ocupado)")
    return "\n".join(lines)


def render_blocks(resp: dict) -> str:
    if resp.get("output"):
        return resp["output"]
    frames = (resp.get("data") or {}).get("frames", [])
    if not frames:
        return "La tabla global de marcos está vacía."
    glyph = {"FREE": ".", "PRIMARY": "P", "REPLICA": "R", "DOWN": "X"}
    count = {k: 0 for k in glyph}
    for f in frames:
        count[f.get("state", "FREE")] = count.get(f.get("state", "FREE"), 0) + 1
    lines = [f"Marcos: {len(frames)} total | libres {count['FREE']} | primarios {count['PRIMARY']} "
             f"| réplicas {count['REPLICA']} | en nodos caídos {count['DOWN']}",
             "Leyenda: . libre  P primario  R réplica  X nodo caído"]
    row = 64
    for i in range(0, len(frames), row):
        chunk = "".join(glyph.get(f.get("state", "FREE"), "?") for f in frames[i:i + row])
        lines.append(f"{i:>5}  {chunk}")
    return "\n".join(lines)


# ------------------------------------------------------------------ shell
class Shell:
    COMMANDS = ("ls", "mkdir", "rm", "chmod", "put", "get", "stat",
                "df", "nodes", "blocks", "help", "clear")

    def __init__(self, client: DFSClient, show_progress: bool = True):
        self.client = client
        self.show_progress = show_progress

    def execute(self, line: str, progress: Optional[Callable[[int, int], None]] = None) -> Result:
        try:
            args = split_line(line)
        except ValueError as exc:
            return Result(False, f"error de sintaxis: {exc}")
        return self.dispatch(args, progress)

    def dispatch(self, args: List[str], progress: Optional[Callable[[int, int], None]] = None) -> Result:
        if not args:
            return Result(True, "")
        name, rest = args[0].lower(), args[1:]
        if name not in self.COMMANDS:
            return Result(False, f"{args[0]}: comando no encontrado (escriba 'help')")
        if progress is None and self.show_progress:
            progress = self._console_progress
        try:
            return Result(True, getattr(self, "cmd_" + name)(rest, progress))
        except UsageError as exc:
            return Result(False, f"uso: {exc}")
        except DFSError as exc:
            return Result(False, f"{name}: {exc}")
        except OSError as exc:
            return Result(False, f"{name}: {exc}")

    @staticmethod
    def _console_progress(done: int, total: int) -> None:
        if total <= 0:
            return
        filled = int(30 * done / total)
        sys.stderr.write(f"\r  [{'#' * filled}{'.' * (30 - filled)}] {done}/{total} bloques")
        if done >= total:
            sys.stderr.write("\n")
        sys.stderr.flush()

    # ----------------------------------------------------------- comandos
    def cmd_help(self, args, progress):
        return HELP

    def cmd_clear(self, args, progress):
        os.system("cls" if os.name == "nt" else "clear")
        return ""

    def cmd_ls(self, args, progress):
        long, paths = False, []
        for a in args:
            if a.startswith("-") and len(a) > 1:
                if set(a[1:]) <= {"l"}:
                    long = True
                else:
                    raise UsageError(f"ls [-l] [ruta]  (opción desconocida '{a}')")
            else:
                paths.append(a)
        if len(paths) > 1:
            raise UsageError("ls [-l] [ruta]")
        return render_ls(self.client.ls(paths[0] if paths else "/", long), long)

    def cmd_mkdir(self, args, progress):
        if len(args) != 1:
            raise UsageError("mkdir <ruta>")
        self.client.mkdir(args[0])
        return ""

    def cmd_rm(self, args, progress):
        if len(args) != 1:
            raise UsageError("rm <ruta>")
        self.client.rm(args[0])
        return ""

    def cmd_chmod(self, args, progress):
        if len(args) != 2:
            raise UsageError("chmod <rwx> <ruta>   (ej. chmod r-- /tesis.pdf)")
        if not PERMS_RE.match(args[0]):
            raise UsageError("chmod <rwx> <ruta>   (permisos de la forma rwx, r--, rw-, ---)")
        self.client.chmod(args[0], args[1])
        return ""

    def cmd_put(self, args, progress):
        if not 1 <= len(args) <= 2:
            raise UsageError("put <archivo_local> [ruta_remota]")
        local = os.path.expanduser(args[0])
        remote = args[1] if len(args) == 2 else "/"
        info = self.client.put(local, remote, progress)
        return (f"{info['path']}: {human(info['size_bytes'])} en {info['blocks']} bloque(s), "
                f"{info['replicas']} copia(s) por bloque, {info['seconds']:.2f} s")

    def cmd_get(self, args, progress):
        if not 1 <= len(args) <= 2:
            raise UsageError("get <ruta_remota> [ruta_local]")
        local = os.path.expanduser(args[1]) if len(args) == 2 else (
            posixpath.basename(normalize_path(args[0])) or "root")
        info = self.client.get(args[0], local, progress)
        extra = ""
        if self.client.stats["failovers"]:
            extra = f", failovers acumulados: {self.client.stats['failovers']}"
        return (f"{info['local']}: {human(info['size_bytes'])}, {info['blocks']} bloque(s) "
                f"verificados con SHA-256, {info['seconds']:.2f} s{extra}")

    def cmd_stat(self, args, progress):
        if not 1 <= len(args) <= 2:
            raise UsageError("stat <ruta> [offset_virtual]")
        offset = None
        if len(args) == 2:
            try:
                offset = int(args[1], 0)
            except ValueError:
                raise UsageError("el offset debe ser un entero (decimal o 0x..)") from None
            if offset < 0:
                raise UsageError("el offset no puede ser negativo")
        resp = self.client.stat(args[0], offset)
        return resp.get("output") or "(el Coordinador no devolvió detalle de stat)"

    def cmd_df(self, args, progress):
        return render_nodes(self.client.df())

    def cmd_nodes(self, args, progress):
        return render_nodes(self.client.nodes())

    def cmd_blocks(self, args, progress):
        return render_blocks(self.client.blocks())

    # --------------------------------------------------------- interactivo
    def interactive(self) -> None:
        print("DFS tolerante a fallas — consola del cliente ('help' para ayuda, 'exit' para salir)")
        try:
            import readline  # noqa: F401  (historial con flechas, si existe)
        except ImportError:
            pass
        while True:
            try:
                line = input("dfs> ")
            except EOFError:
                print()
                break
            except KeyboardInterrupt:
                print()
                continue
            if line.strip() in ("exit", "quit"):
                break
            res = self.execute(line)
            if res.text:
                print(res.text, file=sys.stdout if res.ok else sys.stderr)


# ------------------------------------------------------------------- main
def add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", "-C", help="ruta de config.json")
    parser.add_argument("--coordinator", metavar="HOST:PUERTO",
                        help="dirección del Coordinador o de cualquier nodo vivo")
    parser.add_argument("--standby", metavar="HOST:PUERTO",
                        help="dirección de respaldo opcional del Coordinador")


def client_from_args(args) -> DFSClient:
    cfg = load_config(args.config)
    coord = parse_addr(args.coordinator) if args.coordinator else None
    standby = parse_addr(args.standby) if getattr(args, "standby", None) else None
    return DFSClient(cfg, coordinator=coord, standby=standby)


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="dfs", description="Cliente del DFS tolerante a fallas")
    add_common_args(parser)
    parser.add_argument("command", nargs=argparse.REMAINDER, help="comando a ejecutar (opcional)")
    args = parser.parse_args(argv)
    try:
        shell = Shell(client_from_args(args))
    except ConfigError as exc:
        print(f"Error de configuración: {exc}", file=sys.stderr)
        return 2
    if args.command:
        res = shell.dispatch(args.command)
        if res.text:
            print(res.text, file=sys.stdout if res.ok else sys.stderr)
        return 0 if res.ok else 1
    shell.interactive()
    return 0


if __name__ == "__main__":
    sys.exit(main())
