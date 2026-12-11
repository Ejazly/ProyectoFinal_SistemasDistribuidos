"""Persistencia del coordinador en SQLite (patrón: coordinador con cola en disco).

Toda la cola, el estado de cada trabajo, los nodos conocidos, los envíos (grids) y
el historial de eventos viven en un archivo SQLite dentro del volumen `coord_state`.
Si el coordinador se cae, al reiniciar se abre el mismo archivo y nada se pierde.

- journal_mode=WAL + synchronous=FULL: cada COMMIT queda en disco antes de responder.
- Cada cambio de estado se hace dentro de `with store.tx():` (una transacción): o se
  aplica completo o no se aplica nada.
"""
import contextlib
import json
import os
import sqlite3
import threading

ESQUEMA = """
CREATE TABLE IF NOT EXISTS trabajos (
    job_id        TEXT PRIMARY KEY,
    model_type    TEXT NOT NULL,
    config_json   TEXT NOT NULL,
    seed          INTEGER NOT NULL,
    data_version  TEXT NOT NULL,
    state         TEXT NOT NULL,           -- pendiente | corriendo | terminado | fallido
    node_id       TEXT DEFAULT '',
    attempts      INTEGER DEFAULT 0,
    reassigned    INTEGER DEFAULT 0,
    enqueued_at   REAL NOT NULL,
    started_at    REAL DEFAULT 0,
    finished_at   REAL DEFAULT 0,
    timeout_s     INTEGER DEFAULT 0,
    last_epoch    INTEGER DEFAULT 0,
    total_epochs  INTEGER DEFAULT 0,
    last_loss     REAL,
    metrics_json  TEXT DEFAULT '',
    model_path    TEXT DEFAULT '',
    train_seconds REAL DEFAULT 0,
    error         TEXT DEFAULT '',
    orden         INTEGER NOT NULL          -- orden de llegada (FIFO)
);
CREATE INDEX IF NOT EXISTS idx_trabajos_estado ON trabajos(state);

CREATE TABLE IF NOT EXISTS nodos (
    node_id    TEXT PRIMARY KEY,
    cpus       INTEGER,
    memory_mb  INTEGER,
    slots_json TEXT,
    first_seen REAL,
    last_seen  REAL,
    alive      INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS envios (
    submission_id TEXT PRIMARY KEY,
    model_type    TEXT,
    job_ids_json  TEXT,
    creado        REAL,
    cerrado       INTEGER DEFAULT 0,
    mejor_job_id  TEXT DEFAULT '',
    mejor_valor   REAL
);

CREATE TABLE IF NOT EXISTS eventos (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms        INTEGER,
    type         TEXT,
    job_id       TEXT,
    node_id      TEXT,
    payload_json TEXT
);
"""

ESTADOS = ("pendiente", "corriendo", "terminado", "fallido")


class Store:
    def __init__(self, path: str):
        if path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.path = path
        # Un solo objeto conexión protegido por un lock: el coordinador es un solo proceso.
        self._con = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._con.row_factory = sqlite3.Row
        self._lock = threading.RLock()
        self._en_tx = 0
        with self._lock:
            if path != ":memory:":
                self._con.execute("PRAGMA journal_mode=WAL")
            self._con.execute("PRAGMA synchronous=FULL")
            self._con.executescript(ESQUEMA)

    def close(self):
        with self._lock:
            self._con.close()

    # ---------- transacciones ----------
    @contextlib.contextmanager
    def tx(self):
        """Transacción (anidable: solo la más externa hace BEGIN/COMMIT)."""
        with self._lock:
            if self._en_tx == 0:
                self._con.execute("BEGIN IMMEDIATE")
            self._en_tx += 1
            try:
                yield self
            except BaseException:
                self._en_tx -= 1
                if self._en_tx == 0:
                    self._con.execute("ROLLBACK")
                raise
            else:
                self._en_tx -= 1
                if self._en_tx == 0:
                    self._con.execute("COMMIT")

    def _q(self, sql, args=()):
        with self._lock:
            return self._con.execute(sql, args).fetchall()

    def _x(self, sql, args=()):
        with self._lock:
            return self._con.execute(sql, args)

    # ---------- trabajos ----------
    def trabajo(self, job_id):
        filas = self._q("SELECT * FROM trabajos WHERE job_id=?", (job_id,))
        return dict(filas[0]) if filas else None

    def insertar_trabajo(self, job_id, model_type, config_json, seed, data_version, ahora):
        orden = self._q("SELECT COALESCE(MAX(orden), 0) + 1 FROM trabajos")[0][0]
        self._x("""INSERT INTO trabajos (job_id, model_type, config_json, seed, data_version, state,
                   enqueued_at, orden) VALUES (?, ?, ?, ?, ?, 'pendiente', ?, ?)""",
                (job_id, model_type, config_json, int(seed), data_version, ahora, orden))

    def actualizar_trabajo(self, job_id, **campos):
        if not campos:
            return
        sets = ", ".join(f"{k}=?" for k in campos)
        self._x(f"UPDATE trabajos SET {sets} WHERE job_id=?", (*campos.values(), job_id))

    def trabajos(self, state=None, node_id=None, job_ids=None):
        sql, args, cond = "SELECT * FROM trabajos", [], []
        if state:
            cond.append("state=?")
            args.append(state)
        if node_id is not None:
            cond.append("node_id=?")
            args.append(node_id)
        if job_ids:
            cond.append(f"job_id IN ({','.join('?' * len(job_ids))})")
            args.extend(job_ids)
        if cond:
            sql += " WHERE " + " AND ".join(cond)
        sql += " ORDER BY orden"
        return [dict(r) for r in self._q(sql, args)]

    def pendientes(self, model_types):
        """Pendientes de los tipos indicados, en orden de llegada."""
        if not model_types:
            return []
        marcas = ",".join("?" * len(model_types))
        return [dict(r) for r in self._q(
            f"SELECT * FROM trabajos WHERE state='pendiente' AND model_type IN ({marcas}) ORDER BY orden",
            list(model_types))]

    def conteo(self):
        cuenta = {e: 0 for e in ESTADOS}
        for fila in self._q("SELECT state, COUNT(*) FROM trabajos GROUP BY state"):
            cuenta[fila[0]] = fila[1]
        cuenta["reasignados"] = self._q("SELECT COUNT(*) FROM trabajos WHERE reassigned > 0")[0][0]
        return cuenta

    # ---------- nodos ----------
    def guardar_nodo(self, node_id, cpus, memory_mb, slots, ahora):
        self._x("""INSERT INTO nodos (node_id, cpus, memory_mb, slots_json, first_seen, last_seen, alive)
                   VALUES (?, ?, ?, ?, ?, ?, 1)
                   ON CONFLICT(node_id) DO UPDATE SET cpus=excluded.cpus, memory_mb=excluded.memory_mb,
                   slots_json=excluded.slots_json, last_seen=excluded.last_seen, alive=1""",
                (node_id, cpus, memory_mb, json.dumps(slots), ahora, ahora))

    def marcar_nodo(self, node_id, alive, ahora=None):
        if ahora is None:
            self._x("UPDATE nodos SET alive=? WHERE node_id=?", (1 if alive else 0, node_id))
        else:
            self._x("UPDATE nodos SET alive=?, last_seen=? WHERE node_id=?", (1 if alive else 0, ahora, node_id))

    def todos_los_nodos_caidos(self):
        self._x("UPDATE nodos SET alive=0")

    def nodos(self):
        return [dict(r) for r in self._q("SELECT * FROM nodos ORDER BY first_seen")]

    # ---------- envíos (grid search) ----------
    def insertar_envio(self, submission_id, model_type, job_ids, ahora):
        self._x("""INSERT OR IGNORE INTO envios (submission_id, model_type, job_ids_json, creado)
                   VALUES (?, ?, ?, ?)""", (submission_id, model_type, json.dumps(job_ids), ahora))

    def envios_abiertos(self):
        return [dict(r) for r in self._q("SELECT * FROM envios WHERE cerrado=0")]

    def cerrar_envio(self, submission_id, mejor_job_id, mejor_valor):
        self._x("UPDATE envios SET cerrado=1, mejor_job_id=?, mejor_valor=? WHERE submission_id=?",
                (mejor_job_id or "", mejor_valor, submission_id))

    # ---------- historial de eventos ----------
    def guardar_evento(self, ev):
        self._x("INSERT INTO eventos (ts_ms, type, job_id, node_id, payload_json) VALUES (?, ?, ?, ?, ?)",
                (ev["ts_ms"], ev["type"], ev["job_id"], ev["node_id"], ev["payload_json"]))
