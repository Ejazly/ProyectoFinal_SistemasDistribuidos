"""La base de datos central (SQLite) del servicio de datos.

Tablas:
  version      qué data_version está cargada y el SHA-256 de cada archivo
  objetos      una fila por objeto anotado (lo mismo que objetos.csv)
  recortes     una fila por recorte: id, grupo, split e imagen 64x64x3 (BLOB)
  archivos     los archivos completos (objetos.csv, recortes.npy, VERSION.json)
               para que los nodos los descarguen tal cual
  checkpoints  el último checkpoint de cada trabajo (para continuar en otra computadora)
  resultados   un resultado por job_id: métricas y modelo entrenado
  nodos        en qué computadora (equipo) corre cada nodo

Esta clase no sabe nada de gRPC: así se puede probar sola.
"""
import csv
import hashlib
import json
import os
import sqlite3
import threading
import time

ESQUEMA = """
CREATE TABLE IF NOT EXISTS version (
    data_version TEXT PRIMARY KEY, sha_objetos TEXT, sha_recortes TEXT, importado_en REAL);
CREATE TABLE IF NOT EXISTS objetos (
    id TEXT PRIMARY KEY, escena TEXT, split TEXT, categoria TEXT, grupo TEXT,
    distancia REAL, ancho REAL, largo REAL, alto REAL, visibilidad INTEGER,
    puntos_lidar INTEGER, puntos_radar INTEGER, velocidad REAL, idx_recorte INTEGER);
CREATE INDEX IF NOT EXISTS idx_objetos_split ON objetos(split);
CREATE TABLE IF NOT EXISTS recortes (
    idx INTEGER PRIMARY KEY, id TEXT, grupo TEXT, split TEXT, img BLOB);
CREATE TABLE IF NOT EXISTS archivos (
    nombre TEXT PRIMARY KEY, sha256 TEXT, tamano INTEGER, contenido BLOB);
CREATE TABLE IF NOT EXISTS checkpoints (
    job_id TEXT PRIMARY KEY, epoca INTEGER, nodo TEXT, datos BLOB, actualizado REAL);
CREATE TABLE IF NOT EXISTS resultados (
    job_id TEXT PRIMARY KEY, metrics_json TEXT, nodo TEXT, nombre_modelo TEXT, modelo BLOB, guardado_en REAL);
CREATE TABLE IF NOT EXISTS nodos (
    nodo TEXT PRIMARY KEY, equipo TEXT, plataforma TEXT, visto REAL);
"""

ARCHIVOS = ("objetos.csv", "recortes.npy", "VERSION.json")
GRUPOS = ("vehiculo", "peaton", "otros")
SPLITS = ("train", "val", "test")
TABLAS = ("objetos", "recortes", "archivos", "checkpoints", "resultados", "nodos")


def sha256_archivo(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


class BaseDatos:
    def __init__(self, ruta):
        if ruta != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(ruta)), exist_ok=True)
        self.ruta = ruta
        self._con = sqlite3.connect(ruta, check_same_thread=False, isolation_level=None)
        self._lock = threading.RLock()
        with self._lock:
            if ruta != ":memory:":
                self._con.execute("PRAGMA journal_mode=WAL")
            self._con.execute("PRAGMA synchronous=NORMAL")
            self._con.executescript(ESQUEMA)

    def cerrar(self):
        with self._lock:
            self._con.close()

    def _q(self, sql, args=()):
        with self._lock:
            return self._con.execute(sql, args).fetchall()

    # ------------------------------------------------------------ carga inicial
    def version(self):
        filas = self._q("SELECT data_version, sha_objetos, sha_recortes FROM version")
        return filas[0] if filas else None

    def importar(self, data_dir, log=print):
        """Carga data/ en la base, solo si cambió (compara el SHA-256 de VERSION.json).
        Devuelve True si importó, False si ya estaba al día."""
        with open(os.path.join(data_dir, "VERSION.json"), encoding="utf-8") as f:
            info = json.load(f)
        sha = info.get("sha256", {})
        actual = self.version()
        if actual and actual[1] == sha.get("objetos.csv") and actual[2] == sha.get("recortes.npy"):
            return False
        import numpy as np

        log(f"importando {data_dir} a la base de datos (data_version={info['data_version']})...")
        t0 = time.time()
        with self._lock:
            c = self._con
            c.execute("BEGIN IMMEDIATE")
            try:
                for t in ("version", "objetos", "recortes", "archivos"):
                    c.execute(f"DELETE FROM {t}")
                with open(os.path.join(data_dir, "objetos.csv"), encoding="utf-8") as f:
                    filas = [(r["id"], r["escena"], r["split"], r["categoria"], r["grupo"], float(r["distancia"]),
                              float(r["ancho"]), float(r["largo"]), float(r["alto"]), int(r["visibilidad"]),
                              int(r["puntos_lidar"]), int(r["puntos_radar"]), float(r["velocidad"]),
                              int(r["idx_recorte"])) for r in csv.DictReader(f)]
                c.executemany("INSERT INTO objetos VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", filas)
                rec = np.load(os.path.join(data_dir, "recortes.npy"))
                c.executemany("INSERT INTO recortes VALUES (?,?,?,?,?)",
                              ((i, bytes(r["id"]).decode(errors="ignore").rstrip("\x00"), GRUPOS[int(r["grupo"])],
                                SPLITS[int(r["split"])], r["img"].tobytes()) for i, r in enumerate(rec)))
                for nombre in ARCHIVOS:
                    ruta = os.path.join(data_dir, nombre)
                    with open(ruta, "rb") as f:
                        contenido = f.read()
                    c.execute("INSERT INTO archivos VALUES (?,?,?,?)",
                              (nombre, hashlib.sha256(contenido).hexdigest(), len(contenido), contenido))
                c.execute("INSERT INTO version VALUES (?,?,?,?)",
                          (info["data_version"], sha.get("objetos.csv"), sha.get("recortes.npy"), time.time()))
                c.execute("COMMIT")
            except BaseException:
                c.execute("ROLLBACK")
                raise
        log(f"importados {len(filas)} objetos y {len(rec)} recortes en {time.time() - t0:.1f} s")
        return True

    # ------------------------------------------------------------ archivos
    def info_archivo(self, nombre):
        filas = self._q("SELECT sha256, tamano FROM archivos WHERE nombre=?", (nombre,))
        return filas[0] if filas else None

    def leer_archivo(self, nombre, trozo=1 << 20):
        """Generador con el contenido del archivo en trozos de 1 MB (sin cargarlo entero)."""
        info = self.info_archivo(nombre)
        if info is None:
            raise KeyError(nombre)
        rowid = self._q("SELECT rowid FROM archivos WHERE nombre=?", (nombre,))[0][0]
        with self._lock:
            blob = self._con.blobopen("archivos", "contenido", rowid, readonly=True)
        try:
            while True:
                with self._lock:
                    datos = blob.read(trozo)
                if not datos:
                    break
                yield datos, info[1]
        finally:
            with self._lock:
                blob.close()

    # ------------------------------------------------------------ nodos
    def registrar_nodo(self, nodo, equipo, plataforma):
        with self._lock:
            self._con.execute("INSERT INTO nodos VALUES (?,?,?,?) ON CONFLICT(nodo) DO UPDATE SET "
                              "equipo=excluded.equipo, plataforma=excluded.plataforma, visto=excluded.visto",
                              (nodo, equipo, plataforma, time.time()))

    # ------------------------------------------------------------ checkpoints
    def guardar_checkpoint(self, job_id, epoca, nodo, datos):
        """Solo se guarda si la época es mayor que la guardada: un nodo lento con un
        checkpoint viejo no puede pisar el avance de otro nodo."""
        with self._lock:
            fila = self._con.execute("SELECT epoca FROM checkpoints WHERE job_id=?", (job_id,)).fetchone()
            if fila and fila[0] >= epoca:
                return False
            self._con.execute("INSERT OR REPLACE INTO checkpoints VALUES (?,?,?,?,?)",
                              (job_id, epoca, nodo, datos, time.time()))
            return True

    def obtener_checkpoint(self, job_id):
        filas = self._q("SELECT epoca, nodo, datos FROM checkpoints WHERE job_id=?", (job_id,))
        return filas[0] if filas else None

    # ------------------------------------------------------------ resultados
    def guardar_resultado(self, job_id, metrics_json, nodo, nombre_modelo, modelo):
        """Resultado único: el primero que llega se queda; los demás se descartan."""
        with self._lock:
            cur = self._con.execute("INSERT OR IGNORE INTO resultados VALUES (?,?,?,?,?,?)",
                                    (job_id, metrics_json, nodo, nombre_modelo, modelo, time.time()))
            return cur.rowcount == 1

    def listar_resultados(self):
        return self._q("SELECT job_id, metrics_json, nodo, LENGTH(modelo), guardado_en FROM resultados "
                       "ORDER BY guardado_en")

    # ------------------------------------------------------------ resumen
    def resumen(self):
        v = self.version()
        conteos = {t: self._q(f"SELECT COUNT(*) FROM {t}")[0][0] for t in TABLAS}
        por_split = dict(self._q("SELECT split, COUNT(*) FROM objetos GROUP BY split"))
        por_grupo = dict(self._q("SELECT grupo, COUNT(*) FROM recortes GROUP BY grupo"))
        nodos = self._q("SELECT nodo, equipo, plataforma FROM nodos ORDER BY equipo, nodo")
        tam = 0
        if self.ruta != ":memory:":
            for sufijo in ("", "-wal"):
                if os.path.exists(self.ruta + sufijo):
                    tam += os.path.getsize(self.ruta + sufijo)
        return {"data_version": v[0] if v else "", "tablas": conteos, "objetos_por_split": por_split,
                "recortes_por_grupo": por_grupo, "bytes_total": tam, "nodos": nodos, "ruta": self.ruta}
