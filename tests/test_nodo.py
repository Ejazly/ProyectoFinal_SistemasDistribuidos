"""Pruebas de la lógica del nodo que no necesitan gRPC ni Docker.

Correr desde la carpeta del proyecto:  python -m unittest discover -s tests -v
"""
import os
import random
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.job_id import compute_job_id  # noqa: E402
from worker import storage  # noqa: E402
from worker.bulkhead import Bulkhead  # noqa: E402
from worker.retry import backoff_delay, call_with_retry  # noqa: E402
from worker.runner import JobRunner  # noqa: E402
from worker.settings import Settings  # noqa: E402


class FakeRpcError(Exception):
    def __init__(self, name):
        self._name = name

    def code(self):
        return type("Code", (), {"name": self._name})()


class TestJobId(unittest.TestCase):
    def test_determinista_y_sin_importar_orden(self):
        a = compute_job_id("mlp", {"lr": 0.01, "capas": [32]}, "v1", 42)
        b = compute_job_id("mlp", {"capas": [32], "lr": 0.01}, "v1", 42)
        self.assertEqual(a, b)
        self.assertNotEqual(a, compute_job_id("mlp", {"capas": [32], "lr": 0.01}, "v1", 43))


class TestRetry(unittest.TestCase):
    def test_reintenta_errores_pasajeros(self):
        calls, sleeps = [], []

        def fn():
            calls.append(1)
            if len(calls) < 3:
                raise FakeRpcError("UNAVAILABLE")
            return "ok"

        self.assertEqual(call_with_retry(fn, sleep=sleeps.append, rng=random.Random(1)), "ok")
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(sleeps), 2)

    def test_no_reintenta_errores_definitivos(self):
        calls = []

        def fn():
            calls.append(1)
            raise FakeRpcError("INVALID_ARGUMENT")

        with self.assertRaises(FakeRpcError):
            call_with_retry(fn, sleep=lambda s: None)
        self.assertEqual(len(calls), 1)

    def test_maximo_de_intentos(self):
        calls = []

        def fn():
            calls.append(1)
            raise FakeRpcError("DEADLINE_EXCEEDED")

        with self.assertRaises(FakeRpcError):
            call_with_retry(fn, max_attempts=4, sleep=lambda s: None)
        self.assertEqual(len(calls), 4)

    def test_backoff_crece_y_tiene_tope(self):
        rng = random.Random(0)
        for attempt in range(10):
            d = backoff_delay(attempt, 0.5, 8.0, rng)
            self.assertGreaterEqual(d, 0)
            self.assertLessEqual(d, min(8.0, 0.5 * 2 ** attempt))


class TestBulkhead(unittest.TestCase):
    def test_limites_por_modelo_y_total(self):
        b = Bulkhead({"lineal": 4, "mlp": 2, "cnn": 1}, max_total=4)
        self.assertTrue(b.try_acquire("cnn"))
        self.assertFalse(b.try_acquire("cnn"))          # una sola CNN
        self.assertTrue(b.try_acquire("mlp"))
        self.assertTrue(b.try_acquire("mlp"))
        self.assertFalse(b.try_acquire("mlp"))
        self.assertEqual(b.free_slots(), {"lineal": 1, "mlp": 0, "cnn": 0})
        self.assertTrue(b.try_acquire("lineal"))
        self.assertFalse(b.try_acquire("lineal"))       # tope total = 4
        b.release("cnn")
        self.assertEqual(b.free_slots()["cnn"], 1)
        self.assertFalse(b.try_acquire("svm"))          # modelo no soportado


class TestStorage(unittest.TestCase):
    def test_solo_un_resultado_por_job(self):
        with tempfile.TemporaryDirectory() as d:
            final = os.path.join(d, "job-1")
            t1 = storage.new_temp_dir(d, "job-1", "n1")
            t2 = storage.new_temp_dir(d, "job-1", "n2")
            storage.write_json_atomic(os.path.join(t1, "metrics.json"), {"rmse": 1})
            storage.write_json_atomic(os.path.join(t2, "metrics.json"), {"rmse": 2})
            self.assertTrue(storage.publish_dir(t1, final))
            self.assertFalse(storage.publish_dir(t2, final))   # el segundo se descarta
            self.assertEqual(storage.read_json(os.path.join(final, "metrics.json")), {"rmse": 1})
            self.assertFalse(os.path.exists(t2))

    def test_limpia_temporales_huerfanos(self):
        with tempfile.TemporaryDirectory() as d:
            propio = storage.new_temp_dir(d, "cnn-abc", "nodo-a")      # de este nodo
            viejo = storage.new_temp_dir(d, "cnn-def", "nodo-b")       # de otro, viejo
            reciente = storage.new_temp_dir(d, "cnn-ghi", "nodo-b")    # de otro, reciente
            parecido = storage.new_temp_dir(d, "mlp-x", "otro-nodo-a")  # no es de nodo-a
            os.utime(viejo, (0, 0))
            borrados = storage.cleanup_temp_dirs(d, "nodo-a", max_age_s=3600)
            self.assertFalse(os.path.exists(propio))
            self.assertFalse(os.path.exists(viejo))
            self.assertTrue(os.path.exists(reciente))
            self.assertTrue(os.path.exists(parecido))
            self.assertEqual(len(borrados), 2)
            self.assertEqual(storage.cleanup_temp_dirs(os.path.join(d, "no-existe"), "x", 1), [])


def _settings(tmp):
    s = Settings()
    s.node_id = "test"
    s.results_dir = os.path.join(tmp, "results")
    s.checkpoint_dir = os.path.join(tmp, "ckpt")
    s.data_dir = tmp
    s.fake_pipelines = True
    os.makedirs(s.results_dir)
    return s


def _job(**config):
    cfg = {"epochs": 3, "seconds_per_epoch": 0.2, **config}
    return {"job_id": compute_job_id("mlp", cfg, "v1", 42), "model_type": "mlp",
            "config": cfg, "seed": 42, "data_version": "v1", "timeout_s": 30}


class TestRunner(unittest.TestCase):
    def test_entrena_publica_y_reporta_progreso(self):
        with tempfile.TemporaryDirectory() as tmp:
            progress = []
            r = JobRunner(_settings(tmp), on_progress=lambda j, p: progress.append(p))
            out = r.run(_job())
            self.assertTrue(out.success, out.error)
            self.assertFalse(out.reused)
            self.assertTrue(os.path.isfile(os.path.join(out.model_path, "model.json")))
            self.assertEqual([p["epoch"] for p in progress], [1, 2, 3])
            self.assertFalse(os.path.exists(os.path.join(tmp, "ckpt", out.job_id)))  # se limpia

    def test_repetir_no_reentrena_y_da_mismas_metricas(self):
        with tempfile.TemporaryDirectory() as tmp:
            r = JobRunner(_settings(tmp))
            a = r.run(_job())
            b = r.run(_job())
            self.assertTrue(b.reused)
            self.assertEqual(a.metrics, b.metrics)

    def test_misma_semilla_mismas_metricas_en_otro_nodo(self):
        with tempfile.TemporaryDirectory() as t1, tempfile.TemporaryDirectory() as t2:
            a = JobRunner(_settings(t1)).run(_job())
            b = JobRunner(_settings(t2)).run(_job())
            self.assertEqual(a.metrics, b.metrics)

    def test_timeout_mata_el_proceso_y_conserva_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            s = _settings(tmp)
            job = _job(epochs=10, seconds_per_epoch=0.5)
            job["timeout_s"] = 2
            out = JobRunner(s).run(job)
            self.assertFalse(out.success)
            self.assertTrue(out.retryable)
            self.assertIn("timeout", out.error)
            self.assertFalse(os.path.exists(os.path.join(s.results_dir, job["job_id"])))
            from pipelines.utils import load_checkpoint
            ck = load_checkpoint(os.path.join(s.checkpoint_dir, job["job_id"]))
            self.assertIsNotNone(ck)
            self.assertGreater(ck["epoch"], 0)

            # Reasignado: otro intento continúa desde el checkpoint y termina.
            job["timeout_s"] = 30
            progress = []
            out2 = JobRunner(s, on_progress=lambda j, p: progress.append(p["epoch"])).run(job)
            self.assertTrue(out2.success, out2.error)
            self.assertEqual(progress[0], ck["epoch"] + 1)

            # Y da las mismas métricas que una corrida sin interrupciones.
            with tempfile.TemporaryDirectory() as tmp2:
                job3 = dict(job, timeout_s=30)
                limpio = JobRunner(_settings(tmp2)).run(job3)
            self.assertEqual(out2.metrics, limpio.metrics)

    def test_modelo_inexistente_no_es_reintentable(self):
        with tempfile.TemporaryDirectory() as tmp:
            s = _settings(tmp)
            s.fake_pipelines = False
            job = _job()
            job["model_type"] = "svm"
            out = JobRunner(s).run(job)
            self.assertFalse(out.success)
            self.assertFalse(out.retryable)

    def test_dos_nodos_a_la_vez_un_solo_resultado(self):
        with tempfile.TemporaryDirectory() as tmp:
            s = _settings(tmp)
            outs = []
            ths = [threading.Thread(target=lambda: outs.append(JobRunner(s).run(_job())))
                   for _ in range(2)]
            [t.start() for t in ths]
            [t.join() for t in ths]
            self.assertTrue(all(o.success for o in outs))
            self.assertEqual(sum(not o.reused for o in outs), 1)
            dirs = [d for d in os.listdir(s.results_dir) if not d.startswith(".")]
            self.assertEqual(len(dirs), 1)


if __name__ == "__main__":
    unittest.main()
