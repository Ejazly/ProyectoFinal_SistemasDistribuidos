"""Estado en memoria del dashboard, armado con los eventos del coordinador (StreamEvents),
con GetStatus y con el resumen de la base de datos central. No depende de gRPC: se
puede probar solo.

Además del estado de cada trabajo, guarda "segmentos": cada vez que un trabajo corre
en un nodo, desde que se asigna hasta que termina, se corta o falla. Con eso se dibuja
la línea de tiempo por nodo (los carriles del dashboard).
"""
import collections
import json
import threading
import time

ESTADOS = ("pendiente", "corriendo", "terminado", "fallido")
MOTIVOS = {"nodo_caido": "su nodo se cayó", "timeout": "se venció el plazo", "error": "falló el entrenamiento",
           "huerfano": "ningún nodo lo estaba corriendo"}
MAX_SEGMENTOS = 500


def _ms():
    return int(time.time() * 1000)


class EstadoDashboard:
    def __init__(self, max_log=300):
        self._lock = threading.Lock()
        self.nodos = {}
        self.trabajos = {}
        self.grids = []
        self.segmentos = []          # dicts: job_id, nodo, modelo, intento, inicio, fin, final
        self.log = collections.deque(maxlen=max_log)
        self.seq = 0
        self.version = 0
        self.conectado = False
        self.bd = {"conectada": False}
        self.equipos = {}            # nodo -> {"equipo": ..., "plataforma": ...}

    # ------------------------------------------------------------------ ayudas
    def _trabajo(self, job_id):
        return self.trabajos.setdefault(job_id, {
            "job_id": job_id, "modelo": job_id.split("-")[0], "estado": "pendiente", "nodo": "", "intentos": 0,
            "reasignado": 0, "epoca": 0, "total": 0, "loss": None, "losses": [], "metricas": None})

    def _nodo(self, node_id):
        return self.nodos.setdefault(node_id, {
            "node_id": node_id, "vivo": True, "listo": True, "breaker": "cerrado", "corriendo": [],
            "slots": {}, "cpus": None, "memory_mb": None, "caido_en": None})

    def _anotar(self, nivel, texto, ts_ms=None):
        self.seq += 1
        hora = time.strftime("%H:%M:%S", time.localtime((ts_ms or _ms()) / 1000))
        self.log.append((self.seq, {"seq": self.seq, "hora": hora, "nivel": nivel, "texto": texto}))

    def _sacar_de_nodos(self, job_id):
        for n in self.nodos.values():
            if job_id in n["corriendo"]:
                n["corriendo"].remove(job_id)

    def _abrir_segmento(self, job_id, nodo, modelo, intento, inicio):
        for s in self.segmentos:
            if s["job_id"] == job_id and s["fin"] is None:
                if s["nodo"] == nodo:
                    return               # ya estaba abierto (instantánea repetida al reconectar)
                s["fin"], s["final"] = inicio, "cortado"
        self.segmentos.append({"job_id": job_id, "nodo": nodo, "modelo": modelo, "intento": intento,
                               "inicio": inicio, "fin": None, "final": None})
        del self.segmentos[:-MAX_SEGMENTOS]

    def _cerrar_segmento(self, job_id, fin, final):
        for s in reversed(self.segmentos):
            if s["job_id"] == job_id and s["fin"] is None:
                s["fin"], s["final"] = fin, final
                return

    def set_conectado(self, valor):
        with self._lock:
            if valor != self.conectado:
                self.conectado = valor
                self._anotar("ok" if valor else "error",
                             "conectado al coordinador" if valor else "el coordinador no responde; reintentando")
                self.version += 1

    # ------------------------------------------------------------------ eventos del coordinador
    def aplicar_evento(self, tipo, job_id="", node_id="", payload=None, ts_ms=None):
        p = payload if isinstance(payload, dict) else json.loads(payload or "{}")
        ts = ts_ms or _ms()
        with self._lock:
            inst = p.get("instantanea", False)
            if tipo == "nodo_estado":
                n = self._nodo(node_id)
                for k in ("vivo", "listo", "breaker", "corriendo", "slots", "cpus", "memory_mb"):
                    if k in p:
                        n[k] = list(p[k]) if k == "corriendo" else p[k]
            elif tipo == "nodo_registrado":
                n = self._nodo(node_id)
                n.update(vivo=True, caido_en=None, slots=p.get("slots", {}), cpus=p.get("cpus"),
                         memory_mb=p.get("memory_mb"))
                self._anotar("ok", f"el nodo {node_id[:6]} {'volvió a registrarse' if p.get('reregistro') else 'se registró'}", ts)
            elif tipo == "nodo_caido":
                n = self._nodo(node_id)
                n.update(vivo=False, corriendo=[], caido_en=ts)
                self._anotar("error", f"el nodo {node_id[:6]} dejó de mandar heartbeat: caído. "
                                      f"{len(p.get('trabajos', []))} trabajo(s) vuelven a la cola", ts)
            elif tipo == "breaker":
                self._nodo(node_id)["breaker"] = p.get("estado", "cerrado")
                self._anotar("warn" if p.get("estado") != "cerrado" else "ok",
                             f"circuit breaker del nodo {node_id[:6]}: {p.get('estado', '').replace('_', ' ')}", ts)
            elif tipo == "encolado":
                t = self._trabajo(job_id)
                t["modelo"] = p.get("modelo", t["modelo"])
                t["config"] = p.get("config")
                if p.get("reactivado"):
                    t["estado"] = "pendiente"
            elif tipo == "duplicado":
                self._anotar("info", f"{job_id} se envió de nuevo; ya existía ({p.get('estado_actual')}), no se repite", ts)
            elif tipo == "asignado":
                t = self._trabajo(job_id)
                t.update(estado="corriendo", nodo=node_id, intentos=p.get("intento", t["intentos"]))
                t["modelo"] = p.get("modelo", t["modelo"])
                if not inst:
                    t.update(epoca=0, total=0)
                n = self._nodo(node_id)
                if job_id not in n["corriendo"]:
                    n["corriendo"].append(job_id)
                self._abrir_segmento(job_id, node_id, t["modelo"], t["intentos"], p.get("inicio_ms") or ts)
                if t["intentos"] > 1 and not inst:
                    self._anotar("warn", f"{job_id} pasa al nodo {node_id[:6]} (intento {t['intentos']})", ts)
            elif tipo == "progreso":
                t = self._trabajo(job_id)
                t.update(epoca=p.get("epoca", 0), total=p.get("total", 0), loss=p.get("loss"))
                if not inst and p.get("loss") is not None:
                    t["losses"] = (t["losses"] + [p["loss"]])[-60:]
                if t["estado"] == "pendiente":
                    t["estado"], t["nodo"] = "corriendo", node_id
            elif tipo == "terminado":
                t = self._trabajo(job_id)
                t.update(estado="terminado", nodo=node_id, metricas=p.get("metricas"))
                self._sacar_de_nodos(job_id)
                self._cerrar_segmento(job_id, ts, "terminado")
                self._anotar("ok", f"{job_id} terminó en el nodo {node_id[:6]} ({p.get('segundos', 0):.1f} s)", ts)
            elif tipo == "reasignado":
                t = self._trabajo(job_id)
                t.update(estado="pendiente", reasignado=t["reasignado"] + 1)
                self._sacar_de_nodos(job_id)
                self._cerrar_segmento(job_id, ts, "cortado")
                self._anotar("warn", f"{job_id} vuelve a la cola: {MOTIVOS.get(p.get('motivo'), p.get('motivo'))}", ts)
            elif tipo == "fallido":
                t = self._trabajo(job_id)
                t["estado"] = "fallido"
                self._sacar_de_nodos(job_id)
                self._cerrar_segmento(job_id, ts, "fallido")
                self._anotar("error", f"{job_id} falló: {p.get('error', '')[:120]}", ts)
            elif tipo == "resultado_descartado":
                self._anotar("info", f"{job_id}: llegó un resultado repetido del nodo {node_id[:6]} y se descartó", ts)
            elif tipo == "grid_terminado":
                self.grids = [g for g in self.grids if g.get("envio") != p.get("envio")] + [p]
                mejor = p.get("mejor", {})
                self._anotar("ok", f"terminó el grid de {p.get('modelo')}: el mejor es {mejor.get('job_id')}", ts)
            elif tipo == "coordinador_iniciado":
                self._anotar("warn", f"el coordinador arrancó y recuperó su cola: {p.get('restaurados')}", ts)
            self.version += 1

    def aplicar_status(self, filas):
        """GetStatus es la fuente de verdad: corrige cualquier evento perdido."""
        with self._lock:
            for f in filas:
                t = self._trabajo(f["job_id"])
                t.update(modelo=f["model_type"], estado=f["state"], nodo=f["node_id"], intentos=f["attempts"],
                         reasignado=f["reassigned"])
                if f.get("metrics_json"):
                    try:
                        t["metricas"] = json.loads(f["metrics_json"])
                    except ValueError:
                        pass
            self.version += 1

    # ------------------------------------------------------------------ base de datos central
    def aplicar_bd(self, resumen):
        """resumen: dict con data_version, tablas, objetos_por_split, recortes_por_grupo,
        bytes_total, nodos [(nodo, equipo, plataforma)], ruta; o None si no responde."""
        with self._lock:
            antes = self.bd.get("conectada")
            if resumen is None:
                self.bd = {**self.bd, "conectada": False}
                if antes:
                    self._anotar("error", "la base de datos central no responde")
            else:
                self.bd = {**resumen, "conectada": True}
                self.equipos = {n: {"equipo": e, "plataforma": p} for n, e, p in resumen.get("nodos", [])}
                if antes is False and "tablas" in self.bd:
                    self._anotar("ok", "conectado a la base de datos central")
            self.version += 1

    # ------------------------------------------------------------------ lo que se manda al navegador
    def instantanea(self):
        with self._lock:
            ahora = _ms()
            conteo = {e: 0 for e in ESTADOS}
            for t in self.trabajos.values():
                conteo[t["estado"]] = conteo.get(t["estado"], 0) + 1
            conteo["reasignados"] = sum(1 for t in self.trabajos.values() if t["reasignado"] > 0)
            orden = {"corriendo": 0, "pendiente": 1, "fallido": 2, "terminado": 3}
            trabajos = sorted(self.trabajos.values(), key=lambda t: (orden.get(t["estado"], 9), t["job_id"]))
            segs = [dict(s) for s in self.segmentos]
            # Paralelismo real: suma del tiempo de todos los segmentos / tiempo transcurrido.
            t0 = min((s["inicio"] for s in segs), default=None)
            hay_abiertos = any(s["fin"] is None for s in segs)
            t1 = ahora if hay_abiertos or not segs else max(s["fin"] for s in segs)
            transcurrido = (t1 - t0) / 1000 if t0 else 0.0
            ocupado = sum(((s["fin"] or ahora) - s["inicio"]) / 1000 for s in segs)
            nodos = []
            for n in sorted(self.nodos.values(), key=lambda n: n["node_id"]):
                eq = self.equipos.get(n["node_id"], {})
                nodos.append({**n, "equipo": eq.get("equipo") or "sin equipo", "plataforma": eq.get("plataforma", "")})
            return {"conectado": self.conectado, "version": self.version, "ahora": ahora, "conteo": conteo,
                    "nodos": nodos, "trabajos": trabajos, "grids": list(self.grids), "segmentos": segs,
                    "t0": t0, "transcurrido_s": round(transcurrido, 1),
                    "simultaneos": round(ocupado / transcurrido, 2) if transcurrido > 0 else 0.0,
                    "corriendo_aun": hay_abiertos, "bd": dict(self.bd)}

    def log_desde(self, seq):
        with self._lock:
            return [e for s, e in self.log if s > seq]
