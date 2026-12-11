"""Ejecuta un trabajo (un pipeline completo) en un proceso aparte.

Correrlo en otro proceso permite:
  * aplicar el timeout del trabajo: si se vence, el proceso se mata;
  * que un error o falta de memoria en el entrenamiento no tumbe al worker.

Flujo:
  1. Si /results/<job_id>/metrics.json ya existe -> no se entrena de nuevo (idempotencia).
  2. Se entrena en una carpeta temporal; los checkpoints van a /checkpoints/<job_id>
     (compartida), para que otro nodo continúe si este se cae.
  3. Al terminar se publica con rename atómico.
"""
import importlib
import logging
import multiprocessing as mp
import os
import queue
import shutil
import sys
import threading
import time
import traceback
from dataclasses import dataclass

from worker import storage

log = logging.getLogger("runner")

# "spawn": el proceso hijo arranca limpio, sin heredar los hilos de gRPC del padre.
CTX = mp.get_context("spawn")

EXIT_OK = 0
EXIT_ERROR = 2          # error en el entrenamiento: se puede reintentar
EXIT_INVALID = 3        # configuración o modelo inválido: no tiene caso reintentar


@dataclass
class JobOutcome:
    job_id: str
    success: bool
    metrics: dict = None
    model_path: str = ""
    train_seconds: float = 0.0
    error: str = ""
    retryable: bool = True
    reused: bool = False   # True si el resultado ya existía y no se volvió a entrenar


def _child_main(job, data_dir, out_dir, ckpt_dir, progress_q, fake):
    """Código que corre dentro del proceso hijo."""
    try:
        from pipelines.utils import set_seeds
        set_seeds(job["seed"])
        module_name = "pipelines.fake" if fake else f"pipelines.{job['model_type']}"
        try:
            pipeline = importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            _write_error(out_dir, f"No existe el pipeline {module_name}: {exc}")
            sys.exit(EXIT_INVALID)

        def report_progress(epoch, total_epochs, loss):
            progress_q.put({"epoch": int(epoch), "total_epochs": int(total_epochs),
                            "loss": float(loss)})

        metrics = pipeline.run(
            config=job["config"],
            data_dir=data_dir,
            out_dir=out_dir,
            seed=job["seed"],
            checkpoint_dir=ckpt_dir,
            report_progress=report_progress,
        )
        storage.write_json_atomic(os.path.join(out_dir, storage.METRICS_FILE), metrics)
        sys.exit(EXIT_OK)
    except SystemExit:
        raise
    except (ValueError, KeyError, TypeError) as exc:
        _write_error(out_dir, f"Configuración inválida: {exc!r}\n{traceback.format_exc()}")
        sys.exit(EXIT_INVALID)
    except BaseException:  # noqa: BLE001
        _write_error(out_dir, traceback.format_exc())
        sys.exit(EXIT_ERROR)


def _write_error(out_dir, text):
    try:
        with open(os.path.join(out_dir, "error.txt"), "w", encoding="utf-8") as f:
            f.write(text)
    except OSError:
        pass


class JobRunner:
    def __init__(self, settings, on_progress=None):
        self.s = settings
        self.on_progress = on_progress or (lambda job_id, p: None)
        self._active = {}
        self._lock = threading.Lock()

    def run(self, job: dict) -> JobOutcome:
        """job = {job_id, model_type, config(dict), seed, data_version, timeout_s}"""
        job_id = job["job_id"]
        final_dir = os.path.join(self.s.results_dir, job_id)

        # 1) Idempotencia: el resultado ya existe -> se devuelve sin entrenar.
        if storage.result_exists(final_dir):
            log.info("[%s] ya tenía resultado; no se vuelve a entrenar", job_id)
            return JobOutcome(job_id, True, storage.read_json(os.path.join(final_dir, storage.METRICS_FILE)),
                              final_dir, 0.0, reused=True)

        tmp_dir = storage.new_temp_dir(self.s.results_dir, job_id, self.s.node_id)
        ckpt_dir = os.path.join(self.s.checkpoint_dir, job_id)
        os.makedirs(ckpt_dir, exist_ok=True)

        timeout = job.get("timeout_s") or self.s.default_timeouts.get(job["model_type"], 600)
        progress_q = CTX.Queue()
        proc = CTX.Process(target=_child_main,
                           args=(job, self.s.data_dir, tmp_dir, ckpt_dir, progress_q, self.s.fake_pipelines),
                           name=f"job-{job_id}")
        start = time.monotonic()
        proc.start()
        with self._lock:
            self._active[job_id] = proc
        log.info("[%s] iniciado (pid %s, plazo %ss)", job_id, proc.pid, timeout)

        timed_out = False
        try:
            while proc.is_alive():
                self._drain(progress_q, job_id)
                if time.monotonic() - start > timeout:
                    timed_out = True
                    log.warning("[%s] se venció el plazo de %ss; se detiene", job_id, timeout)
                    _stop(proc)
                    break
                proc.join(0.5)
            self._drain(progress_q, job_id)
        finally:
            with self._lock:
                self._active.pop(job_id, None)

        elapsed = time.monotonic() - start

        if timed_out:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            # El checkpoint se conserva: el siguiente nodo continúa desde ahí.
            return JobOutcome(job_id, False, train_seconds=elapsed,
                              error=f"timeout de {timeout}s", retryable=True)

        if proc.exitcode == EXIT_OK and storage.result_exists(tmp_dir):
            published = storage.publish_dir(tmp_dir, final_dir)
            metrics = storage.read_json(os.path.join(final_dir, storage.METRICS_FILE))
            shutil.rmtree(ckpt_dir, ignore_errors=True)
            if not published:
                log.info("[%s] otro nodo publicó primero; se descarta este resultado", job_id)
            return JobOutcome(job_id, True, metrics, final_dir, elapsed, reused=not published)

        error = _read_error(tmp_dir) or f"el proceso terminó con código {proc.exitcode}"
        shutil.rmtree(tmp_dir, ignore_errors=True)
        return JobOutcome(job_id, False, train_seconds=elapsed, error=error[-2000:],
                          retryable=proc.exitcode != EXIT_INVALID)

    def stop_all(self):
        """Al apagar el nodo, detener los entrenamientos en curso."""
        with self._lock:
            procs = list(self._active.values())
        for p in procs:
            _stop(p)

    def _drain(self, q, job_id):
        while True:
            try:
                p = q.get_nowait()
            except queue.Empty:
                return
            try:
                self.on_progress(job_id, p)
            except Exception:  # noqa: BLE001
                log.debug("no se pudo reportar progreso", exc_info=True)


def _stop(proc):
    proc.terminate()
    proc.join(5)
    if proc.is_alive():
        proc.kill()
        proc.join(5)


def _read_error(tmp_dir):
    path = os.path.join(tmp_dir, "error.txt")
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            return f.read()
    return ""
