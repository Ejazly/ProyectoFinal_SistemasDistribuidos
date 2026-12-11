"""Proceso principal del nodo (worker).

Hilos:
  * health      -> responde /health para Docker.
  * heartbeat   -> avisa al coordinador cada N segundos que el nodo sigue vivo.
  * principal   -> pide trabajo cuando hay espacio (consumidores competidores),
                   lanza cada trabajo en su propio hilo respetando el bulkhead.
"""
import logging
import os
import signal
import sys
import threading
import time

import grpc

from worker import storage
from worker.bulkhead import Bulkhead
from worker.client import CoordinatorClient
from worker.health import HealthState, start_health_server
from worker.retry import backoff_delay
from worker.runner import JobRunner
from worker.settings import Settings

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
log = logging.getLogger("worker")


class Worker:
    def __init__(self, settings: Settings):
        self.s = settings
        self.stop = threading.Event()
        self.health = HealthState()
        self.bulkhead = Bulkhead(settings.slots, settings.max_concurrent)
        self.client = CoordinatorClient(settings)
        self.runner = JobRunner(settings, on_progress=self._on_progress)
        self.running_jobs = {}            # job_id -> model_type
        self.outbox = []                  # resultados que no se pudieron reportar todavía
        self.lock = threading.Lock()
        self.registered = threading.Event()

    # ---------- arranque ----------
    def check_data(self) -> bool:
        if self.s.fake_pipelines:
            return True
        missing = [f for f in self.s.required_data_files
                   if not os.path.exists(os.path.join(self.s.data_dir, f))]
        if missing:
            log.error("faltan datos preparados en %s: %s", self.s.data_dir, missing)
            return False
        return True

    def register_forever(self):
        """Se registra con el coordinador; si no está arriba, espera con backoff."""
        attempt = 0
        while not self.stop.is_set():
            try:
                reply = self.client.register(cpus=_cpu_limit(), memory_mb=_memory_limit_mb())
                if reply.heartbeat_interval_s > 0:
                    self.s.heartbeat_interval_s = reply.heartbeat_interval_s
                self.registered.set()
                self.health.update(registered=True)
                log.info("registrado como %s en %s (slots %s)", self.s.node_id,
                         self.s.coordinator_addr, self.s.slots)
                return
            except grpc.RpcError as exc:
                delay = backoff_delay(min(attempt, 5), self.s.retry_base_s, self.s.retry_cap_s)
                log.warning("no se pudo registrar (%s); reintento en %.1fs", exc.code().name, delay)
                attempt += 1
                self.stop.wait(delay)

    # ---------- heartbeat ----------
    def heartbeat_loop(self):
        while not self.stop.is_set():
            if self.registered.is_set():
                with self.lock:
                    running = list(self.running_jobs)
                try:
                    reply = self.client.heartbeat(running, ready=self.health.ready)
                    if not reply.known:
                        # El coordinador se reinició y no nos conoce: registrarse otra vez.
                        log.warning("el coordinador no conoce este nodo; registrándose de nuevo")
                        self.registered.clear()
                        self.health.update(registered=False)
                        threading.Thread(target=self.register_forever, daemon=True).start()
                except grpc.RpcError as exc:
                    log.warning("heartbeat falló: %s", exc.code().name)
            self.stop.wait(self.s.heartbeat_interval_s)

    # ---------- bucle principal ----------
    def cleanup_temp(self):
        """Antes de aceptar trabajos: borrar temporales huérfanos de nodos caídos."""
        try:
            removed = storage.cleanup_temp_dirs(self.s.results_dir, self.s.node_id, self.s.tmp_max_age_s)
            if removed:
                log.info("se borraron %d carpetas temporales huérfanas: %s", len(removed), removed)
        except OSError as exc:
            log.warning("no se pudieron limpiar los temporales: %s", exc)

    def run(self):
        self.cleanup_temp()
        start_health_server(self.health, self.s.health_port)
        self.health.update(data_ok=self.check_data(), info={"node_id": self.s.node_id})
        threading.Thread(target=self.heartbeat_loop, name="heartbeat", daemon=True).start()
        self.register_forever()

        while not self.stop.is_set():
            self.flush_outbox()
            if not self.health.ready:
                self.stop.wait(self.s.poll_interval_s)
                continue

            free = self.bulkhead.free_slots()
            if sum(free.values()) == 0:
                self.stop.wait(0.5)
                continue

            try:
                job = self.client.request_job(free)
            except grpc.RpcError as exc:
                log.warning("RequestJob falló: %s", exc.code().name)
                self.stop.wait(self.s.poll_interval_s)
                continue

            if job is None:
                self.stop.wait(self.s.poll_interval_s)
                continue

            if not self.bulkhead.try_acquire(job["model_type"]):
                # No debería pasar: el coordinador nos dio un tipo sin espacio. Se devuelve.
                log.warning("[%s] sin espacio para %s; se devuelve a la cola", job["job_id"], job["model_type"])
                self._report(_failed(job["job_id"], "sin espacio en el bulkhead del nodo"))
                continue

            with self.lock:
                self.running_jobs[job["job_id"]] = job["model_type"]
            threading.Thread(target=self.execute, args=(job,), name=f"job-{job['job_id']}",
                             daemon=True).start()

        log.info("deteniendo nodo...")
        self.runner.stop_all()

    def execute(self, job):
        try:
            log.info("[%s] %s intento %s: %s", job["job_id"], job["model_type"],
                     job.get("attempt"), job["config"])
            outcome = self.runner.run(job)
            if outcome.success:
                log.info("[%s] terminado en %.1fs: %s", job["job_id"], outcome.train_seconds, outcome.metrics)
            else:
                log.warning("[%s] falló: %s", job["job_id"], outcome.error.splitlines()[-1:] or outcome.error)
            self._report(outcome)
        finally:
            self.bulkhead.release(job["model_type"])
            with self.lock:
                self.running_jobs.pop(job["job_id"], None)

    def _report(self, outcome):
        try:
            ack = self.client.report_result(outcome)
            if not ack.accepted:
                log.info("[%s] el coordinador descartó el resultado: %s", outcome.job_id, ack.message)
        except grpc.RpcError as exc:
            # El resultado ya está en disco; se vuelve a reportar más tarde.
            log.warning("[%s] no se pudo reportar (%s); queda pendiente", outcome.job_id, exc.code().name)
            with self.lock:
                self.outbox.append(outcome)

    def flush_outbox(self):
        with self.lock:
            pending, self.outbox = self.outbox, []
        for outcome in pending:
            self._report(outcome)

    def _on_progress(self, job_id, p):
        self.client.report_progress(job_id, p["epoch"], p["total_epochs"], p["loss"])


def _failed(job_id, error):
    from worker.runner import JobOutcome
    return JobOutcome(job_id, False, error=error, retryable=True)


def _cpu_limit() -> int:
    try:  # cgroup v2: "max 100000" o "200000 100000"
        quota, period = open("/sys/fs/cgroup/cpu.max").read().split()
        if quota != "max":
            return max(1, int(int(quota) / int(period)))
    except (OSError, ValueError):
        pass
    return os.cpu_count() or 1


def _memory_limit_mb() -> int:
    try:
        v = open("/sys/fs/cgroup/memory.max").read().strip()
        if v != "max":
            return int(v) // (1024 * 1024)
    except (OSError, ValueError):
        pass
    return 0


def main():
    worker = Worker(Settings())

    def handle_signal(signum, _frame):
        log.info("señal %s recibida", signum)
        worker.stop.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    worker.run()
    sys.exit(0)


if __name__ == "__main__":
    main()
