"""Servidor gRPC del coordinador: implementa el servicio Coordinator de proto/pipeline.proto.

Este archivo solo traduce mensajes protobuf <-> llamadas a coordinator/nucleo.py,
donde vive toda la lógica (cola, estados, idempotencia, reasignación, breaker).
"""
import json
import logging
import os
import signal
import sys
import threading
from concurrent import futures

import grpc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pipeline_pb2 as pb  # noqa: E402
import pipeline_pb2_grpc as pb_grpc  # noqa: E402
from coordinator.eventos import Bus  # noqa: E402
from coordinator.monitor import iniciar_monitor  # noqa: E402
from coordinator.nucleo import Coordinador, ErrorValidacion  # noqa: E402
from coordinator.settings import Settings  # noqa: E402
from coordinator.store import Store  # noqa: E402

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("coord")


def _evento_pb(ev):
    return pb.Event(type=ev["type"], job_id=ev["job_id"], node_id=ev["node_id"],
                    payload_json=ev["payload_json"], ts_ms=ev["ts_ms"])


def _metricas_con_tiempo(t):
    """metrics_json + "segundos_entrenamiento" (el .proto no tiene un campo para el tiempo)."""
    if t["state"] != "terminado":
        return t["metrics_json"] or ""
    met = json.loads(t["metrics_json"] or "{}")
    met["segundos_entrenamiento"] = round(t["train_seconds"] or 0.0, 3)
    return json.dumps(met, ensure_ascii=False)


class Servicio(pb_grpc.CoordinatorServicer):
    def __init__(self, coord: Coordinador):
        self.c = coord

    # ---------------- usuario / dashboard ----------------
    def SubmitJob(self, req, ctx):
        try:
            ids = self.c.enviar(req.model_type, req.config_json, req.grid_json, req.seed, req.data_version)
        except ErrorValidacion as exc:
            ctx.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        return pb.SubmitReply(job_ids=ids)

    def GetStatus(self, req, ctx):
        filas = self.c.estado(list(req.job_ids))
        return pb.StatusReply(jobs=[pb.JobStatus(
            job_id=t["job_id"], model_type=t["model_type"], state=t["state"], node_id=t["node_id"] or "",
            attempts=t["attempts"], reassigned=t["reassigned"], metrics_json=_metricas_con_tiempo(t),
            model_path=t["model_path"] or "") for t in filas])

    def StreamEvents(self, req, ctx):
        sub = self.c.bus.suscribir()
        log.info("nuevo suscriptor de eventos (%d en total)", self.c.bus.suscriptores())
        try:
            for ev in self.c.instantanea():
                yield _evento_pb(ev)
            while ctx.is_active() and not sub.cerrado:
                ev = sub.siguiente(timeout=1.0)
                if ev is not None:
                    yield _evento_pb(ev)
            while (ev := sub.siguiente(timeout=0)) is not None and ctx.is_active():
                yield _evento_pb(ev)
            if sub.cerrado:
                log.warning("suscriptor demasiado lento: se cierra su flujo (bulkhead)")
        finally:
            self.c.bus.desuscribir(sub)

    # ---------------- nodos ----------------
    def RegisterNode(self, req, ctx):
        intervalo = self.c.registrar_nodo(req.node_id, req.cpus, req.memory_mb, dict(req.slots))
        return pb.RegisterReply(accepted=True, heartbeat_interval_s=intervalo)

    def Heartbeat(self, req, ctx):
        return pb.HeartbeatReply(known=self.c.latido(req.node_id, list(req.running_jobs), req.ready))

    def RequestJob(self, req, ctx):
        a = self.c.pedir_trabajo(req.node_id, dict(req.free_slots))
        if a is None:
            return pb.JobAssignment(has_job=False)
        return pb.JobAssignment(has_job=True, job_id=a["job_id"], model_type=a["model_type"],
                                config_json=a["config_json"], seed=a["seed"], data_version=a["data_version"],
                                timeout_s=a["timeout_s"], attempt=a["attempt"])

    def ReportProgress(self, req, ctx):
        ok = self.c.progreso(req.node_id, req.job_id, req.epoch, req.total_epochs, req.loss)
        return pb.Ack(accepted=ok, message="" if ok else "progreso ignorado")

    def ReportResult(self, req, ctx):
        ok, msg = self.c.resultado(req.node_id, req.job_id, req.success, req.metrics_json, req.model_path,
                                   req.train_seconds, req.error, req.retryable)
        return pb.Ack(accepted=ok, message=msg)


def main():
    cfg = Settings()
    store = Store(cfg.db_path)
    bus = Bus(cfg.max_cola_suscriptor)
    coord = Coordinador(cfg, store, bus)
    coord.restaurar()

    detener = threading.Event()
    iniciar_monitor(coord, detener)

    # Cada StreamEvents ocupa un hilo mientras está abierto: se dejan hilos de sobra.
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=32))
    pb_grpc.add_CoordinatorServicer_to_server(Servicio(coord), server)
    server.add_insecure_port(f"[::]:{cfg.port}")
    server.start()
    log.info("coordinador escuchando en :%d | heartbeat %ss x %d | plazos %s | despacho %s | estado en %s",
             cfg.port, cfg.heartbeat_interval_s, cfg.missed_heartbeats, cfg.timeouts, cfg.despacho, cfg.db_path)

    def apagar(signum, _frame):
        log.info("señal %s: apagando (el estado ya está en disco)", signum)
        detener.set()
        server.stop(grace=3)

    signal.signal(signal.SIGTERM, apagar)
    signal.signal(signal.SIGINT, apagar)
    server.wait_for_termination()
    store.close()


if __name__ == "__main__":
    main()
