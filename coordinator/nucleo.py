"""Lógica del coordinador, separada de gRPC para poder probarla sin red.

coordinator/server.py solo traduce los mensajes del .proto a llamadas de esta clase.

Estados de un trabajo:  pendiente -> corriendo -> terminado | fallido
"Reasignado" no es un estado: es un contador (reassigned) y un evento; el trabajo
vuelve a "pendiente" y otro nodo lo toma.
"""
import contextlib
import hashlib
import json
import logging
import math
import threading
import time

from common.job_id import canonical_json
from common.lotes import CRITERIO, ErrorValidacion, elegir_mejor, trabajos_de_peticion
from coordinator import cola
from coordinator.breaker import Breaker
from coordinator.eventos import crear_evento, limpiar

log = logging.getLogger("coord")

__all__ = ["Coordinador", "ErrorValidacion"]


class Nodo:
    """Lo que el coordinador sabe de un nodo EN MEMORIA (desde que este proceso arrancó)."""

    def __init__(self, node_id, cpus, memory_mb, slots, ahora, breaker):
        self.node_id = node_id
        self.cpus = cpus
        self.memory_mb = memory_mb
        self.slots = dict(slots)
        self.last_seen = ahora
        self.ready = True
        self.vivo = True
        self.corriendo = set()       # lo que el nodo dijo en su último heartbeat
        self.breaker = breaker


class Coordinador:
    def __init__(self, cfg, store, bus, reloj=time.time):
        self.cfg = cfg
        self.store = store
        self.bus = bus
        self.reloj = reloj
        self._lock = threading.RLock()
        self.nodos = {}                  # node_id -> Nodo (solo los registrados desde el arranque)
        self.faltas = {}                 # job_id -> latidos seguidos en que su nodo no lo reportó
        self.t_inicio = reloj()
        self.t_primera_asignacion = None
        self.fin_reportado = False

    # ------------------------------------------------------------------ utilidades
    @contextlib.contextmanager
    def _op(self):
        """Una operación = una transacción SQLite. Los eventos se guardan en la misma
        transacción y se publican a los suscriptores DESPUÉS del commit."""
        with self._lock:
            pend = []
            with self.store.tx():
                yield pend
                for ev in pend:
                    self.store.guardar_evento(ev)
            for ev in pend:
                self.bus.publicar(ev)

    @staticmethod
    def _emitir(pend, tipo, job_id="", node_id="", **payload):
        pend.append(crear_evento(tipo, job_id, node_id, **payload))

    def _nuevo_breaker(self):
        return Breaker(self.cfg.breaker_fallas, self.cfg.breaker_espera_s)

    def _payload_nodo(self, n: Nodo):
        return {"vivo": n.vivo, "listo": n.ready, "corriendo": sorted(n.corriendo),
                "breaker": n.breaker.estado, "slots": n.slots, "cpus": n.cpus, "memory_mb": n.memory_mb}

    def _quitar_de_nodo(self, job_id, node_id):
        n = self.nodos.get(node_id)
        if n:
            n.corriendo.discard(job_id)
        self.faltas.pop(job_id, None)

    # ------------------------------------------------------------------ arranque
    def restaurar(self):
        """Al arrancar: el estado de la cola ya está en SQLite. Ningún nodo es conocido
        todavía (se re-registran solos al recibir known=False). Los trabajos 'corriendo'
        se respetan durante GRACIA_REINICIO_S para dar tiempo a que su nodo vuelva."""
        with self._op() as pend:
            self.store.todos_los_nodos_caidos()
            conteo = self.store.conteo()
            self._emitir(pend, "coordinador_iniciado", restaurados=conteo,
                         gracia_reinicio_s=self.cfg.gracia_reinicio_s)
        log.info("estado restaurado de %s: %s", self.store.path, conteo)
        return conteo

    # ------------------------------------------------------------------ usuario
    def enviar(self, model_type, config_json, grid_json, seed, data_version):
        """SubmitJob. Lanza ErrorValidacion (-> INVALID_ARGUMENT) si la petición no es válida.
        Idempotente: el mismo trabajo siempre da el mismo job_id y no se encola dos veces."""
        dv = data_version or self.cfg.data_version
        trabajos = trabajos_de_peticion(model_type, config_json, grid_json, seed, dv)
        ids = [jid for jid, _ in trabajos]
        envio = hashlib.sha256(canonical_json({"m": model_type, "ids": ids}).encode()).hexdigest()[:12]
        ahora = self.reloj()
        nuevos = 0
        with self._op() as pend:
            for jid, cfg in trabajos:
                t = self.store.trabajo(jid)
                if t is None:
                    self.store.insertar_trabajo(jid, model_type, canonical_json(cfg), seed, dv, ahora)
                    self._emitir(pend, "encolado", jid, modelo=model_type, config=cfg, envio=envio)
                    nuevos += 1
                elif t["state"] == "fallido":
                    # Reintento manual explícito: no es un duplicado, el trabajo no tenía resultado.
                    self.store.actualizar_trabajo(jid, state="pendiente", attempts=0, error="",
                                                  started_at=0, finished_at=0)
                    self._emitir(pend, "encolado", jid, modelo=model_type, config=cfg, envio=envio,
                                 reactivado=True)
                    nuevos += 1
                else:
                    self._emitir(pend, "duplicado", jid, estado_actual=t["state"])
            self.store.insertar_envio(envio, model_type, ids, ahora)
            if nuevos:
                self.fin_reportado = False
            self._revisar_envios(pend)
        log.info("SubmitJob %s: %d trabajos (%d nuevos, %d ya existían)", model_type, len(ids), nuevos,
                 len(ids) - nuevos)
        return ids

    def estado(self, job_ids=None):
        return self.store.trabajos(job_ids=list(job_ids) if job_ids else None)

    # ------------------------------------------------------------------ nodos
    def registrar_nodo(self, node_id, cpus, memory_mb, slots):
        ahora = self.reloj()
        with self._op() as pend:
            previo = self.nodos.get(node_id)
            conocido_antes = previo is not None or any(n["node_id"] == node_id for n in self.store.nodos())
            n = Nodo(node_id, cpus, memory_mb, slots, ahora,
                     previo.breaker if previo else self._nuevo_breaker())
            self.nodos[node_id] = n
            self.store.guardar_nodo(node_id, cpus, memory_mb, dict(slots), ahora)
            self._emitir(pend, "nodo_registrado", node_id=node_id, slots=dict(slots), cpus=cpus,
                         memory_mb=memory_mb, reregistro=conocido_antes)
            self._emitir(pend, "nodo_estado", node_id=node_id, **self._payload_nodo(n))
        log.info("nodo %s %s (cpus=%s, mem=%sMB, slots=%s)", node_id,
                 "re-registrado" if conocido_antes else "registrado", cpus, memory_mb, dict(slots))
        return int(round(self.cfg.heartbeat_interval_s))

    def latido(self, node_id, running_jobs, ready):
        """Heartbeat. Devuelve False si el coordinador no conoce al nodo (se reinició o lo
        dio por caído): el nodo debe volver a registrarse."""
        ahora = self.reloj()
        running = set(running_jobs)
        with self._op() as pend:
            n = self.nodos.get(node_id)
            if n is None or not n.vivo:
                return False
            cambio = running != n.corriendo or bool(ready) != n.ready
            n.last_seen, n.corriendo, n.ready = ahora, running, bool(ready)

            # Reconciliación: trabajos que el coordinador cree que corre este nodo, pero el
            # nodo no los menciona (p. ej. se perdió la respuesta de RequestJob, o el nodo se
            # reinició). Después de LATIDOS_HUERFANO latidos así, vuelven a la cola.
            for t in self.store.trabajos(state="corriendo", node_id=node_id):
                jid = t["job_id"]
                if jid in running:
                    self.faltas.pop(jid, None)
                    continue
                if ahora - t["started_at"] < 2 * self.cfg.heartbeat_interval_s:
                    continue
                self.faltas[jid] = self.faltas.get(jid, 0) + 1
                if self.faltas[jid] >= self.cfg.latidos_huerfano:
                    log.warning("[%s] el nodo %s ya no lo reporta: huérfano", jid, node_id)
                    self._reencolar(pend, t, "huerfano")
            if cambio:
                self._emitir(pend, "nodo_estado", node_id=node_id, **self._payload_nodo(n))
            return True

    def pedir_trabajo(self, node_id, free_slots):
        """RequestJob. Devuelve un dict con la asignación o None si no hay nada para este nodo."""
        ahora = self.reloj()
        with self._op() as pend:
            n = self.nodos.get(node_id)
            if n is None or not n.vivo or not n.ready:
                return None
            n.last_seen = ahora
            if n.breaker.actualizar(ahora):
                self._emitir(pend, "breaker", node_id=node_id, estado=n.breaker.estado)
            if not n.breaker.permite(ahora):
                return None
            tipos = cola.tipos_con_espacio(free_slots)
            t = cola.elegir(self.store.pendientes(tipos), free_slots, self.cfg.despacho)
            if t is None:
                return None
            jid, intento = t["job_id"], t["attempts"] + 1
            plazo = int(self.cfg.timeouts.get(t["model_type"], 600))
            # Primero se confirma en disco y DESPUÉS se responde al nodo.
            self.store.actualizar_trabajo(jid, state="corriendo", node_id=node_id, attempts=intento,
                                          started_at=ahora, timeout_s=plazo, last_epoch=0,
                                          total_epochs=0, last_loss=None)
            n.breaker.al_asignar()
            n.corriendo.add(jid)
            self.faltas.pop(jid, None)
            if self.t_primera_asignacion is None:
                self.t_primera_asignacion = ahora
            self._emitir(pend, "asignado", jid, node_id, intento=intento, plazo_s=plazo,
                         modelo=t["model_type"])
        log.info("[%s] asignado a %s (intento %d, plazo %ss)", jid, node_id, intento, plazo)
        return {"job_id": jid, "model_type": t["model_type"], "config_json": t["config_json"],
                "seed": t["seed"], "data_version": t["data_version"], "timeout_s": plazo,
                "attempt": intento}

    def progreso(self, node_id, job_id, epoch, total_epochs, loss):
        loss = float(loss) if loss is not None and math.isfinite(loss) else None
        with self._op() as pend:
            t = self.store.trabajo(job_id)
            if t is None or t["state"] != "corriendo" or t["node_id"] != node_id:
                return False      # progreso de un nodo que ya no tiene el trabajo: se ignora
            self.store.actualizar_trabajo(job_id, last_epoch=int(epoch), total_epochs=int(total_epochs),
                                          last_loss=loss)
            self._emitir(pend, "progreso", job_id, node_id, epoca=int(epoch), total=int(total_epochs),
                         loss=loss)
            return True

    def resultado(self, node_id, job_id, success, metrics_json="", model_path="", train_seconds=0.0,
                  error="", retryable=True):
        """ReportResult. Devuelve (aceptado, mensaje).

        Resultado único: se acepta el PRIMER éxito de un trabajo que no esté terminado (venga
        del nodo actual o de uno anterior: con la misma semilla el resultado es el mismo).
        Cualquier otro posterior se descarta con accepted=False.
        Un FALLO solo se acepta del nodo que tiene asignado el trabajo ahora mismo.
        """
        ahora = self.reloj()
        with self._op() as pend:
            t = self.store.trabajo(job_id)
            if t is None:
                return False, "job_id desconocido"
            n = self.nodos.get(node_id)

            if success:
                if t["state"] == "terminado":
                    self._emitir(pend, "resultado_descartado", job_id, node_id, motivo="ya_terminado")
                    log.info("[%s] resultado duplicado de %s: descartado", job_id, node_id)
                    return False, "duplicado: este trabajo ya tenía un resultado"
                try:
                    metricas = json.loads(metrics_json or "{}")
                except json.JSONDecodeError:
                    metricas = {"crudo": metrics_json}
                tardio = not (t["state"] == "corriendo" and t["node_id"] == node_id)
                if t["state"] == "corriendo":
                    self._quitar_de_nodo(job_id, t["node_id"])
                self._quitar_de_nodo(job_id, node_id)
                self.store.actualizar_trabajo(
                    job_id, state="terminado", node_id=node_id,
                    metrics_json=json.dumps(limpiar(metricas), ensure_ascii=False),
                    model_path=model_path or "", train_seconds=float(train_seconds or 0.0),
                    finished_at=ahora, error="")
                if n and n.breaker.exito():
                    self._emitir(pend, "breaker", node_id=node_id, estado=n.breaker.estado)
                self._emitir(pend, "terminado", job_id, node_id, metricas=metricas,
                             segundos=float(train_seconds or 0.0), tardio=tardio)
                log.info("[%s] terminado por %s en %.1fs %s", job_id, node_id, train_seconds or 0, metricas)
                self._revisar_envios(pend)
                return True, "ok"

            # ---- fallo ----
            if t["state"] != "corriendo" or t["node_id"] != node_id:
                self._emitir(pend, "resultado_descartado", job_id, node_id, motivo="no_asignado")
                return False, "ignorado: el trabajo ya no está asignado a este nodo"
            self._quitar_de_nodo(job_id, node_id)
            if retryable and n and n.breaker.falla(ahora):
                self._emitir(pend, "breaker", node_id=node_id, estado=n.breaker.estado)
                log.warning("breaker ABIERTO para %s (%d fallos seguidos)", node_id, n.breaker.fallas)
            if not retryable:
                self._fallar(pend, t, f"error no reintentable: {error}")
            else:
                motivo = "timeout" if "timeout" in (error or "").lower() else "error"
                self._reencolar(pend, t, motivo, error)
            return True, "error registrado"

    # ------------------------------------------------------------------ transiciones
    def _reencolar(self, pend, t, motivo, error=""):
        """corriendo -> pendiente (reasignado), o -> fallido si ya agotó MAX_ATTEMPTS."""
        self._quitar_de_nodo(t["job_id"], t["node_id"])
        if t["attempts"] >= self.cfg.max_attempts:
            self._fallar(pend, t, f"agotó {self.cfg.max_attempts} intentos (último: {motivo}) {error}".strip())
            return
        self.store.actualizar_trabajo(t["job_id"], state="pendiente", reassigned=t["reassigned"] + 1,
                                      started_at=0, error=(error or "")[-500:])
        self._emitir(pend, "reasignado", t["job_id"], t["node_id"], motivo=motivo, intento=t["attempts"],
                     error=(error or "")[-200:])
        log.warning("[%s] reasignado (motivo: %s, intento %d)", t["job_id"], motivo, t["attempts"])

    def _fallar(self, pend, t, error):
        self._quitar_de_nodo(t["job_id"], t["node_id"])
        self.store.actualizar_trabajo(t["job_id"], state="fallido", error=error[-1000:],
                                      finished_at=self.reloj())
        self._emitir(pend, "fallido", t["job_id"], t["node_id"], error=error[-300:], intentos=t["attempts"])
        log.error("[%s] FALLIDO: %s", t["job_id"], error[-300:])
        self._revisar_envios(pend)

    def _revisar_envios(self, pend):
        """Cierra los grids cuyos trabajos ya terminaron y reporta el mejor."""
        for e in self.store.envios_abiertos():
            ids = json.loads(e["job_ids_json"])
            ts = self.store.trabajos(job_ids=ids)
            if len(ts) < len(ids) or any(t["state"] not in ("terminado", "fallido") for t in ts):
                continue
            res = [(t["job_id"], json.loads(t["metrics_json"] or "{}")) for t in ts if t["state"] == "terminado"]
            mejor, valor = elegir_mejor(e["model_type"], res)
            self.store.cerrar_envio(e["submission_id"], mejor, valor)
            if len(ids) > 1:
                metricas = dict(res).get(mejor, {}) if mejor else {}
                self._emitir(pend, "grid_terminado", envio=e["submission_id"], modelo=e["model_type"],
                             criterio=CRITERIO[e["model_type"]][0],
                             mejor={"job_id": mejor, "valor": valor, "metricas": metricas})
                log.info("grid %s (%s) terminado: mejor %s (%s=%s)", e["submission_id"], e["model_type"],
                         mejor, CRITERIO[e["model_type"]][0], valor)

    # ------------------------------------------------------------------ monitor
    def revisar(self):
        """Lo llama monitor.py cada segundo: nodos caídos, plazos vencidos, huérfanos
        tras un reinicio y breakers que ya pueden probarse de nuevo."""
        ahora = self.reloj()
        with self._op() as pend:
            # 1) Heartbeat: nodos que dejaron de latir.
            for nid, n in self.nodos.items():
                if n.vivo and ahora - n.last_seen > self.cfg.limite_silencio_s:
                    n.vivo = False
                    self.store.marcar_nodo(nid, False)
                    suyos = self.store.trabajos(state="corriendo", node_id=nid)
                    log.error("nodo %s CAÍDO (%.0fs sin heartbeat); %d trabajos devueltos a la cola",
                              nid, ahora - n.last_seen, len(suyos))
                    self._emitir(pend, "nodo_caido", node_id=nid, motivo="heartbeat",
                                 trabajos=[t["job_id"] for t in suyos])
                    for t in suyos:
                        self._reencolar(pend, t, "nodo_caido")
                    n.corriendo.clear()
                    self._emitir(pend, "nodo_estado", node_id=nid, **self._payload_nodo(n))

            # 2) Timeout: trabajos corriendo por más de su plazo (+ margen).
            for t in self.store.trabajos(state="corriendo"):
                if t["started_at"] and ahora - t["started_at"] > t["timeout_s"] + self.cfg.timeout_gracia_s:
                    n = self.nodos.get(t["node_id"])
                    if n and n.breaker.falla(ahora):
                        self._emitir(pend, "breaker", node_id=n.node_id, estado=n.breaker.estado)
                    self._reencolar(pend, t, "timeout", "plazo vencido (detectado por el coordinador)")

            # 3) Tras reiniciar: trabajos "corriendo" cuyo nodo no volvió a registrarse.
            if ahora - self.t_inicio > self.cfg.gracia_reinicio_s:
                for t in self.store.trabajos(state="corriendo"):
                    n = self.nodos.get(t["node_id"])
                    if n is None or not n.vivo:
                        self._reencolar(pend, t, "huerfano", "su nodo no volvió tras el reinicio")

            # 4) Breakers abiertos que ya esperaron.
            for nid, n in self.nodos.items():
                if n.breaker.actualizar(ahora):
                    self._emitir(pend, "breaker", node_id=nid, estado=n.breaker.estado)

            self._revisar_envios(pend)

    def resumen(self):
        """Conteo de la cola + nodos vivos (para el log periódico)."""
        with self._lock:
            c = self.store.conteo()
            vivos = sorted(nid for nid, n in self.nodos.items() if n.vivo)
            total = sum(c[e] for e in ("pendiente", "corriendo", "terminado", "fallido"))
            fin = None
            if total and c["pendiente"] == 0 and c["corriendo"] == 0 and not self.fin_reportado:
                self.fin_reportado = True
                if self.t_primera_asignacion is not None:
                    fin = self.reloj() - self.t_primera_asignacion
            return c, vivos, fin

    def instantanea(self):
        """Eventos que recibe un suscriptor nuevo de StreamEvents antes de los eventos en vivo:
        el estado de cada nodo, cuándo empezó cada trabajo corriendo y su último progreso."""
        with self._lock:
            evs = []
            vistos = set()
            for nid, n in self.nodos.items():
                vistos.add(nid)
                evs.append(crear_evento("nodo_estado", node_id=nid, instantanea=True, **self._payload_nodo(n)))
            for fila in self.store.nodos():
                if fila["node_id"] not in vistos:
                    evs.append(crear_evento("nodo_estado", node_id=fila["node_id"], instantanea=True,
                                            vivo=False, listo=False, corriendo=[], breaker="cerrado",
                                            slots=json.loads(fila["slots_json"] or "{}"),
                                            cpus=fila["cpus"], memory_mb=fila["memory_mb"]))
            for t in self.store.trabajos(state="corriendo"):
                evs.append(crear_evento("asignado", t["job_id"], t["node_id"], instantanea=True,
                                        intento=t["attempts"], plazo_s=t["timeout_s"], modelo=t["model_type"],
                                        inicio_ms=int(t["started_at"] * 1000)))
                if t["total_epochs"]:
                    evs.append(crear_evento("progreso", t["job_id"], t["node_id"], instantanea=True,
                                            epoca=t["last_epoch"], total=t["total_epochs"], loss=t["last_loss"]))
            return evs
