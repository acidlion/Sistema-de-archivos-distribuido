"""client/gui.py — Integrante 4

Interfaz gráfica ligera en Tkinter (solo biblioteca estándar).

    python -m client.gui
    python -m client.gui --coordinator 192.168.1.10:5000

Paneles:
  * Izquierdo : explorador de archivos + barra de herramientas.
  * Derecho   : monitor de DataNodes, mapa de la tabla global de marcos e
                inspector de traducción de direcciones (stat).
  * Inferior  : consola embebida con los mismos comandos que la CLI.

Todo acceso a red se hace en hilos de fondo; la interfaz nunca se bloquea.
Los resultados vuelven al hilo de Tk por una cola que se vacía con after().
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import argparse
import posixpath
import queue
import re
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, simpledialog, ttk
from tkinter.scrolledtext import ScrolledText

from client.cli import PERMS_RE, Shell, add_common_args, client_from_args, human, split_line
from common.config_loader import ConfigError

COLORS = {"FREE": "#d9dde3", "PRIMARY": "#2f6fed", "REPLICA": "#f2a30f", "DOWN": "#e5484d"}
LABELS = {"FREE": "Libre", "PRIMARY": "Primario", "REPLICA": "Réplica", "DOWN": "Nodo caído"}
GREEN, RED, GRAY = "#2ea44f", "#e5484d", "#9aa1ab"
CELL, STEP = 14, 16


class DFSApp(tk.Tk):
    def __init__(self, client):
        super().__init__()
        self.title("Sistema de Archivos Distribuido Tolerante a Fallas — Cliente")
        self.geometry("1280x820")
        self.minsize(1000, 650)

        self.client = client
        self.shell = Shell(client, show_progress=False)
        self.cwd = "/"
        self.entries = {}
        self.nodes = []
        self.frames = []
        self._map_cols = 1
        self._monitor_busy = False
        self.ui_q = queue.Queue()
        self.history, self.hist_pos = [], 0

        try:
            ttk.Style(self).theme_use("clam")
        except tk.TclError:
            pass
        self._build_ui()
        self.after(100, self._pump)
        self.refresh_dir()
        self._tick()

    # =================================================================== UI
    def _build_ui(self):
        self.status = tk.StringVar(value="Conectando con el Coordinador...")
        ttk.Label(self, textvariable=self.status, anchor="w", padding=(8, 2)).pack(side="bottom", fill="x")

        outer = ttk.PanedWindow(self, orient="vertical")
        outer.pack(fill="both", expand=True)
        top = ttk.PanedWindow(outer, orient="horizontal")
        outer.add(top, weight=4)

        left = ttk.Frame(top, padding=6)
        right = ttk.Frame(top, padding=6)
        top.add(left, weight=3)
        top.add(right, weight=2)

        self._build_explorer(left)
        self._build_nodes(right)
        self._build_map(right)
        self._build_inspector(right)
        outer.add(self._build_console(outer), weight=1)

    def _build_explorer(self, parent):
        bar = ttk.Frame(parent)
        bar.pack(fill="x")
        for text, cmd in (("Subir", self.on_upload), ("Descargar", self.on_download),
                          ("Nueva carpeta", self.on_mkdir), ("Cambiar permisos", self.on_chmod),
                          ("Eliminar", self.on_delete), ("Refrescar", self.refresh_all)):
            ttk.Button(bar, text=text, command=cmd).pack(side="left", padx=(0, 4))

        row = ttk.Frame(parent)
        row.pack(fill="x", pady=6)
        ttk.Label(row, text="Ruta:").pack(side="left")
        self.path_var = tk.StringVar(value="/")
        ttk.Entry(row, textvariable=self.path_var, state="readonly").pack(side="left", fill="x", expand=True, padx=4)
        ttk.Button(row, text="Arriba", command=self.go_up).pack(side="left")

        frame = ttk.Frame(parent)
        frame.pack(fill="both", expand=True)
        cols = ("tipo", "tam", "perm", "bloques")
        self.tree = ttk.Treeview(frame, columns=cols, show="tree headings", selectmode="browse")
        self.tree.heading("#0", text="Nombre", anchor="w")
        self.tree.column("#0", width=260, anchor="w")
        for col, text, width, anchor in (("tipo", "Tipo", 70, "w"), ("tam", "Tamaño", 90, "e"),
                                         ("perm", "Permisos", 80, "center"), ("bloques", "Bloques", 70, "e")):
            self.tree.heading(col, text=text)
            self.tree.column(col, width=width, anchor=anchor)
        sb = ttk.Scrollbar(frame, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=sb.set)
        self.tree.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")
        self.tree.bind("<Double-1>", self.on_open)
        self.tree.bind("<<TreeviewSelect>>", self.on_select)

        self.progress = ttk.Progressbar(parent, mode="determinate")
        self.progress.pack(fill="x", pady=(6, 0))

    def _build_nodes(self, parent):
        box = ttk.LabelFrame(parent, text="DataNodes (tiempo real)", padding=4)
        box.pack(fill="x")
        self.nodes_canvas = tk.Canvas(box, height=50, bg="white", highlightthickness=0)
        self.nodes_canvas.pack(fill="x")
        self.nodes_canvas.bind("<Configure>", lambda e: self._draw_nodes())

    def _build_map(self, parent):
        box = ttk.LabelFrame(parent, text="Tabla global de bloques (un cuadro = un marco de 1 MB)", padding=4)
        box.pack(fill="both", expand=True, pady=6)
        legend = ttk.Frame(box)
        legend.pack(fill="x")
        for state in ("FREE", "PRIMARY", "REPLICA", "DOWN"):
            sw = tk.Canvas(legend, width=12, height=12, highlightthickness=0)
            sw.create_rectangle(0, 0, 12, 12, fill=COLORS[state], outline="")
            sw.pack(side="left", padx=(0, 3))
            ttk.Label(legend, text=LABELS[state]).pack(side="left", padx=(0, 10))

        wrap = ttk.Frame(box)
        wrap.pack(fill="both", expand=True, pady=4)
        self.map_canvas = tk.Canvas(wrap, height=150, bg="white", highlightthickness=0)
        sb = ttk.Scrollbar(wrap, orient="vertical", command=self.map_canvas.yview)
        self.map_canvas.configure(yscrollcommand=sb.set)
        self.map_canvas.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")
        self.map_canvas.bind("<Configure>", lambda e: self._draw_map())
        self.map_canvas.bind("<Motion>", self._on_map_hover)
        self.map_canvas.bind("<Button-1>", self._on_map_click)
        self.cell_info = tk.StringVar(value="Pase el cursor sobre un marco; clic para traducirlo.")
        ttk.Label(box, textvariable=self.cell_info).pack(fill="x")

    def _build_inspector(self, parent):
        box = ttk.LabelFrame(parent, text="Inspector de traducción de direcciones (stat)", padding=4)
        box.pack(fill="both", expand=True)
        row = ttk.Frame(box)
        row.pack(fill="x")
        ttk.Label(row, text="Ruta:").pack(side="left")
        self.insp_path = tk.StringVar()
        ttk.Entry(row, textvariable=self.insp_path).pack(side="left", fill="x", expand=True, padx=4)
        ttk.Label(row, text="Offset virtual:").pack(side="left")
        self.insp_off = tk.StringVar()
        ttk.Entry(row, textvariable=self.insp_off, width=12).pack(side="left", padx=4)
        ttk.Button(row, text="Traducir", command=self.on_translate).pack(side="left")
        self.insp_text = ScrolledText(box, height=9, font="TkFixedFont", state="disabled", wrap="none")
        self.insp_text.pack(fill="both", expand=True, pady=(4, 0))

    def _build_console(self, parent):
        box = ttk.LabelFrame(parent, text="Consola", padding=4)
        self.console = ScrolledText(box, height=8, font="TkFixedFont", state="disabled", wrap="word")
        self.console.tag_config("cmd", foreground="#2f6fed")
        self.console.tag_config("err", foreground=RED)
        self.console.pack(fill="both", expand=True)
        row = ttk.Frame(box)
        row.pack(fill="x", pady=(4, 0))
        ttk.Label(row, text="dfs>").pack(side="left")
        self.cmd_var = tk.StringVar()
        entry = ttk.Entry(row, textvariable=self.cmd_var, font="TkFixedFont")
        entry.pack(side="left", fill="x", expand=True, padx=4)
        entry.bind("<Return>", self.on_console_enter)
        entry.bind("<Up>", lambda e: self._history(-1))
        entry.bind("<Down>", lambda e: self._history(1))
        self.log("Escriba 'help' para ver los comandos disponibles.")
        return box

    # ========================================================== hilos / cola
    def run_bg(self, fn, on_ok=None, on_err=None):
        def work():
            try:
                result = fn()
            except Exception as exc:  # noqa: BLE001 - se muestra en la UI
                self.ui_q.put((on_err or self._default_err, exc))
            else:
                self.ui_q.put((on_ok, result))
        threading.Thread(target=work, daemon=True).start()

    def _pump(self):
        try:
            while True:
                cb, arg = self.ui_q.get_nowait()
                if cb:
                    cb(arg)
        except queue.Empty:
            pass
        self.after(100, self._pump)

    def _default_err(self, exc):
        self.log(f"error: {exc}", "err")

    def _progress_cb(self, done, total):          # se llama desde hilos de red
        self.ui_q.put((self._set_progress, (done, total)))

    def _set_progress(self, arg):
        done, total = arg
        self.progress.configure(maximum=max(total, 1), value=done)
        self.status.set(f"Transferencia: {done}/{total} bloques")
        if done >= total:
            self.after(1500, lambda: self.progress.configure(value=0))

    # ============================================================== utilidades
    def log(self, text, tag=None):
        if not text:
            return
        self.console.configure(state="normal")
        if tag:
            self.console.insert("end", text + "\n", tag)
        else:
            self.console.insert("end", text + "\n")
        self.console.see("end")
        self.console.configure(state="disabled")

    def _set_text(self, widget, text):
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.insert("end", text)
        widget.configure(state="disabled")

    def run_args(self, args):
        """Ejecuta un comando de la Shell en segundo plano y refresca la vista."""
        self.log("dfs> " + " ".join(args), "cmd")
        self.run_bg(lambda: self.shell.dispatch(args, self._progress_cb), self._on_cmd_done)

    def _on_cmd_done(self, res):
        self.log(res.text, None if res.ok else "err")
        self.refresh_all()

    def _selected(self, need_file=False):
        sel = self.tree.selection()
        if not sel:
            messagebox.showinfo("Selección", "Seleccione un elemento en el explorador.", parent=self)
            return None
        name = sel[0]
        if need_file and self.entries.get(name, {}).get("type") == "DIR":
            messagebox.showinfo("Selección", "Seleccione un archivo, no un directorio.", parent=self)
            return None
        return name, self.entries.get(name, {}), posixpath.join(self.cwd, name)

    # ============================================================= explorador
    def refresh_all(self):
        self.refresh_dir()
        self.refresh_monitor()

    def refresh_dir(self):
        self.run_bg(lambda: self.client.ls(self.cwd, long=True), self._fill_tree, self._on_dir_err)

    def _on_dir_err(self, exc):
        self.status.set(f"No se pudo listar {self.cwd}: {exc}")

    def _fill_tree(self, resp):
        entries = (resp.get("data") or {}).get("entries")
        if entries is None:
            self.status.set("El Coordinador no envió data.entries para 'ls -l' (ver contrato en api.py)")
            return
        self.path_var.set(self.cwd)
        self.tree.delete(*self.tree.get_children())
        self.entries = {e["name"]: e for e in entries}
        for e in sorted(entries, key=lambda e: (e.get("type") != "DIR", e["name"])):
            is_dir = e.get("type") == "DIR"
            self.tree.insert("", "end", iid=e["name"], text=e["name"] + ("/" if is_dir else ""),
                             values=("Carpeta" if is_dir else "Archivo", human(e.get("size", 0)),
                                     str(e.get("perms", "---"))[-3:], e.get("blocks", 0)))

    def on_open(self, _event):
        sel = self._selected()
        if sel and sel[1].get("type") == "DIR":
            self.cwd = sel[2]
            self.refresh_dir()

    def go_up(self):
        self.cwd = posixpath.dirname(self.cwd.rstrip("/")) or "/"
        self.refresh_dir()

    def on_select(self, _event):
        sel = self.tree.selection()
        if sel and self.entries.get(sel[0], {}).get("type") == "FILE":
            self.insp_path.set(posixpath.join(self.cwd, sel[0]))

    # ------------------------------------------------------------- acciones
    def on_upload(self):
        local = filedialog.askopenfilename(title="Seleccione el archivo a subir", parent=self)
        if local:
            self.run_args(["put", local, posixpath.join(self.cwd, os.path.basename(local))])

    def on_download(self):
        sel = self._selected(need_file=True)
        if not sel:
            return
        dest = filedialog.asksaveasfilename(title="Guardar como", initialfile=sel[0], parent=self)
        if dest:
            self.run_args(["get", sel[2], dest])

    def on_mkdir(self):
        name = simpledialog.askstring("Nueva carpeta", "Nombre de la carpeta:", parent=self)
        if not name:
            return
        if "/" in name or name in (".", ".."):
            messagebox.showerror("Nombre inválido", "El nombre no puede contener '/'.", parent=self)
            return
        self.run_args(["mkdir", posixpath.join(self.cwd, name)])

    def on_chmod(self):
        sel = self._selected()
        if not sel:
            return
        current = str(sel[1].get("perms", "rw-"))[-3:]
        perms = simpledialog.askstring("Cambiar permisos", "Permisos globales (rwx), ej. r--:",
                                       initialvalue=current, parent=self)
        if perms is None:
            return
        if not PERMS_RE.match(perms):
            messagebox.showerror("Permisos inválidos", "Use el formato rwx, por ejemplo r-- o rw-.", parent=self)
            return
        self.run_args(["chmod", perms, sel[2]])

    def on_delete(self):
        sel = self._selected()
        if sel and messagebox.askyesno("Eliminar", f"¿Eliminar {sel[2]}?", parent=self):
            self.run_args(["rm", sel[2]])

    # ================================================================ monitor
    def _tick(self):
        self.refresh_monitor()
        self.after(int(self.client.cfg.heartbeat_interval * 1000), self._tick)

    def refresh_monitor(self):
        if self._monitor_busy:
            return
        self._monitor_busy = True
        self.run_bg(lambda: (self.client.nodes(), self.client.blocks()),
                    self._on_monitor, self._on_monitor_err)

    def _on_monitor_err(self, exc):
        self._monitor_busy = False
        self.status.set(f"Coordinador no disponible: {exc}")

    def _on_monitor(self, result):
        self._monitor_busy = False
        nodes_resp, blocks_resp = result
        self.nodes = (nodes_resp.get("data") or {}).get("nodes", [])
        self.frames = (blocks_resp.get("data") or {}).get("frames", [])
        alive = sum(1 for n in self.nodes if self._alive(n))
        self.status.set(f"Coordinador conectado — {alive}/{len(self.nodes)} DataNodes activos, "
                        f"{len(self.frames)} marcos en el clúster")
        self._draw_nodes()
        self._draw_map()

    @staticmethod
    def _alive(node):
        return str(node.get("state", "")).upper().startswith("ACT")

    def _draw_nodes(self):
        c = self.nodes_canvas
        c.delete("all")
        row_h = 28
        want = max(40, row_h * len(self.nodes) + 8)
        if int(c.cget("height")) != want:
            c.configure(height=want)
        w = max(c.winfo_width(), 360)
        bar0, bar1 = 250, max(310, w - 120)
        for i, n in enumerate(self.nodes):
            y = 6 + i * row_h
            alive = self._alive(n)
            c.create_oval(6, y + 4, 18, y + 16, fill=GREEN if alive else RED, outline="")
            c.create_text(26, y + 10, anchor="w",
                          text=f"Nodo {n.get('node_id', '?')}  {n.get('host', '')}:{n.get('port', '')}")
            cap = float(n.get("capacity_mb", 0)) or 1.0
            used = float(n.get("used_mb", 0))
            c.create_rectangle(bar0, y + 3, bar1, y + 17, fill="#e6e8eb", outline="")
            frac = min(1.0, used / cap)
            c.create_rectangle(bar0, y + 3, bar0 + (bar1 - bar0) * frac, y + 17,
                               fill=GREEN if alive else GRAY, outline="")
            c.create_text(bar1 + 8, y + 10, anchor="w",
                          text=f"{used:.0f}/{cap:.0f} MB" + ("" if alive else "  CAÍDO"))

    def _draw_map(self):
        c = self.map_canvas
        c.delete("all")
        width = c.winfo_width()
        width = width if width > 50 else 450
        self._map_cols = max(1, (width - 4) // STEP)
        for idx, fr in enumerate(self.frames):
            row, col = divmod(idx, self._map_cols)
            x, y = 2 + col * STEP, 2 + row * STEP
            c.create_rectangle(x, y, x + CELL, y + CELL, outline="",
                               fill=COLORS.get(fr.get("state", "FREE"), COLORS["FREE"]))
        rows = -(-len(self.frames) // self._map_cols) if self.frames else 0
        c.configure(scrollregion=(0, 0, width, rows * STEP + 4))

    def _frame_at(self, event):
        c = self.map_canvas
        col = int((c.canvasx(event.x) - 2) // STEP)
        row = int((c.canvasy(event.y) - 2) // STEP)
        if col < 0 or row < 0 or col >= self._map_cols:
            return None
        idx = row * self._map_cols + col
        return self.frames[idx] if 0 <= idx < len(self.frames) else None

    def _on_map_hover(self, event):
        fr = self._frame_at(event)
        if not fr:
            return
        text = f"Marco {fr.get('frame')} · Nodo {fr.get('node_id', '?')} · {LABELS.get(fr.get('state'), '?')}"
        if fr.get("path"):
            text += f" · {fr['path']} (página {fr.get('page', '?')})"
        self.cell_info.set(text)

    def _on_map_click(self, event):
        fr = self._frame_at(event)
        if fr and fr.get("path") is not None and fr.get("page") is not None:
            self.insp_path.set(fr["path"])
            self.insp_off.set(str(int(fr["page"]) * self.client.block_size))
            self.on_translate()

    # ============================================================== inspector
    def on_translate(self):
        path, off = self.insp_path.get().strip(), self.insp_off.get().strip()
        if not path:
            messagebox.showinfo("Inspector", "Indique la ruta de un archivo.", parent=self)
            return
        args = ["stat", path] + ([off] if off else [])
        self.run_bg(lambda: self.shell.dispatch(args),
                    lambda res: self._set_text(self.insp_text, res.text))

    # ================================================================= consola
    def on_console_enter(self, _event):
        line = self.cmd_var.get().strip()
        self.cmd_var.set("")
        if not line:
            return
        self.history.append(line)
        self.hist_pos = len(self.history)
        if line in ("clear", "cls"):
            self._set_text(self.console, "")
            return
        if line in ("exit", "quit"):
            self.destroy()
            return
        try:
            args = split_line(line)
        except ValueError as exc:
            self.log(f"error de sintaxis: {exc}", "err")
            return
        self.run_args(args)

    def _history(self, step):
        if not self.history:
            return "break"
        self.hist_pos = max(0, min(len(self.history), self.hist_pos + step))
        self.cmd_var.set(self.history[self.hist_pos] if self.hist_pos < len(self.history) else "")
        return "break"


def main():
    parser = argparse.ArgumentParser(prog="dfs-gui", description="GUI del DFS tolerante a fallas")
    add_common_args(parser)
    args = parser.parse_args()
    try:
        client = client_from_args(args)
    except ConfigError as exc:
        print(f"Error de configuración: {exc}", file=sys.stderr)
        return 2
    try:
        DFSApp(client).mainloop()
    except tk.TclError as exc:
        print(f"No se pudo abrir la interfaz gráfica: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
