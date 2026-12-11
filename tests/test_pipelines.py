"""Pruebas de los pipelines reales (lineal, MLP, CNN) con datos SINTÉTICOS pequeños.

Comprueban que cumplen la interfaz de pipelines/__init__.py, que con la misma
semilla dan las mismas métricas y que reanudar desde un checkpoint da lo mismo que
no interrumpir. Las de MLP/CNN se saltan si PyTorch no está instalado (en el
contenedor "herramientas" sí está).
"""
import importlib.util
import inspect
import os
import shutil
import sys
import tempfile
import unittest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)

from pipelines import datos as datos_mod  # noqa: E402
from pipelines.utils import set_seeds  # noqa: E402

try:
    import torch  # noqa: F401
    HAY_TORCH = True
except ImportError:
    HAY_TORCH = False


def _preparar():
    spec = importlib.util.spec_from_file_location("preparar_datos", os.path.join(RAIZ, "scripts", "preparar_datos.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class Interrumpir(Exception):
    pass


class BasePipelines(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = tempfile.mkdtemp(prefix="datos_")
        _preparar().main(["--sintetico", "--n", "900", "--salida", cls.data])

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.data, ignore_errors=True)

    def correr(self, modulo, config, seed=42, ckpt=None, progreso=None):
        """Como lo hace el nodo: set_seeds y luego run(...)."""
        out = tempfile.mkdtemp(prefix="out_")
        ckpt = ckpt or tempfile.mkdtemp(prefix="ckpt_")
        self.addCleanup(shutil.rmtree, out, True)
        llamadas = []

        def reportar(epoca, total, loss):
            llamadas.append((epoca, total, loss))
            if progreso:
                progreso(epoca, total, loss)

        set_seeds(seed)
        met = modulo.run(config=config, data_dir=self.data, out_dir=out, seed=seed, checkpoint_dir=ckpt,
                         report_progress=reportar)
        return met, llamadas, os.listdir(out)

    def assertMismasMetricas(self, a, b):
        self.assertEqual(set(a), set(b))
        for k in a:
            if isinstance(a[k], float):
                self.assertAlmostEqual(a[k], b[k], places=6, msg=k)
            else:
                self.assertEqual(a[k], b[k], msg=k)


class TestDatos(BasePipelines):
    def test_particion_por_escena(self):
        import pandas as pd
        df = pd.read_csv(os.path.join(self.data, "objetos.csv"))
        self.assertTrue((df.groupby("escena")["split"].nunique() == 1).all())
        self.assertEqual(set(df["split"]), {"train", "val", "test"})

    def test_recortes_y_reduccion_a_32(self):
        s64, media, desv = datos_mod.cargar_recortes(self.data, 64)
        s32, _, _ = datos_mod.cargar_recortes(self.data, 32)
        self.assertEqual(s64["train"][0].shape[1:], (64, 64, 3))
        self.assertEqual(s32["train"][0].shape[1:], (32, 32, 3))
        self.assertEqual(len(media), 3)
        with self.assertRaises(ValueError):
            datos_mod.cargar_recortes(self.data, 48)

    def test_firma_de_los_tres_pipelines(self):
        esperados = ["config", "data_dir", "out_dir", "seed", "checkpoint_dir", "report_progress"]
        for nombre in ("lineal", "mlp", "cnn"):
            ruta = os.path.join(RAIZ, "pipelines", f"{nombre}.py")
            fuente = open(ruta, encoding="utf-8").read()
            self.assertIn("def run(config, data_dir, out_dir, seed, checkpoint_dir, report_progress)", fuente)
            if nombre != "lineal":
                self.assertIn("num_workers=0", fuente)
                self.assertIn("save_checkpoint", fuente)
                self.assertIn("load_checkpoint", fuente)
        from pipelines import lineal
        self.assertEqual(list(inspect.signature(lineal.run).parameters), esperados)


class TestLineal(BasePipelines):
    def test_interfaz_metricas_y_modelo(self):
        from pipelines import lineal
        met, llamadas, archivos = self.correr(lineal, {"regularizacion": "ridge", "alpha": 1})
        self.assertIn("rmse", met)
        self.assertIn("r2", met)
        self.assertIn("rmse_val", met)
        self.assertEqual(llamadas[-1][:2], (1, 1))
        self.assertIn("model.joblib", archivos)

    def test_reproducible(self):
        from pipelines import lineal
        cfg = {"regularizacion": "lasso", "alpha": 0.1, "normalizar": True}
        self.assertMismasMetricas(self.correr(lineal, cfg)[0], self.correr(lineal, cfg)[0])

    def test_configuracion_invalida(self):
        from pipelines import lineal
        with self.assertRaises(ValueError):
            self.correr(lineal, {"regularizacion": "ridge", "alfa": 1})      # llave mal escrita
        with self.assertRaises(ValueError):
            self.correr(lineal, {"regularizacion": "svm"})

    def test_objetivo_log(self):
        from pipelines import lineal
        met, _, _ = self.correr(lineal, {"regularizacion": "ridge", "alpha": 1, "objetivo": "log_puntos_lidar"})
        self.assertIn("rmse_original", met)


@unittest.skipUnless(HAY_TORCH, "PyTorch no está instalado (correr en el contenedor 'herramientas')")
class TestRedes(BasePipelines):
    MLP = {"capas": [16, 8], "lr": 0.01, "epochs": 4, "batch_size": 64}
    CNN = {"filtros": 4, "capas_conv": 2, "lr": 0.01, "img": 32, "epochs": 3, "batch_size": 64, "aumentar": True}

    def test_mlp_interfaz_y_progreso_por_epoca(self):
        from pipelines import mlp
        met, llamadas, archivos = self.correr(mlp, self.MLP)
        self.assertEqual([c[0] for c in llamadas], [1, 2, 3, 4])
        self.assertIn("rmse", met)
        self.assertIn("model.pt", archivos)

    def test_cnn_interfaz(self):
        from pipelines import cnn
        met, llamadas, archivos = self.correr(cnn, self.CNN)
        self.assertEqual(len(llamadas), 3)
        self.assertEqual(len(met["confusion_matrix"]), 3)
        self.assertTrue(0 <= met["accuracy"] <= 1)
        self.assertIn("model.pt", archivos)

    def test_misma_semilla_mismas_metricas(self):
        from pipelines import cnn, mlp
        self.assertMismasMetricas(self.correr(mlp, self.MLP)[0], self.correr(mlp, self.MLP)[0])
        self.assertMismasMetricas(self.correr(cnn, self.CNN)[0], self.correr(cnn, self.CNN)[0])

    def _reanudar(self, modulo, cfg, cortar_en):
        completo = self.correr(modulo, cfg)[0]
        ckpt = tempfile.mkdtemp(prefix="ckpt_")
        self.addCleanup(shutil.rmtree, ckpt, True)

        def cortar(epoca, total, loss):
            if epoca == cortar_en:
                raise Interrumpir()          # como si el nodo se cayera tras guardar la época

        with self.assertRaises(Interrumpir):
            self.correr(modulo, cfg, ckpt=ckpt, progreso=cortar)
        reanudado, llamadas, _ = self.correr(modulo, cfg, ckpt=ckpt)   # "otro nodo" continúa
        self.assertEqual(llamadas[0][0], cortar_en + 1)                 # no empezó desde 0
        self.assertMismasMetricas(completo, reanudado)

    def test_mlp_reanudar_da_lo_mismo_que_no_interrumpir(self):
        from pipelines import mlp
        self._reanudar(mlp, self.MLP, cortar_en=2)

    def test_cnn_reanudar_da_lo_mismo_que_no_interrumpir(self):
        from pipelines import cnn
        self._reanudar(cnn, self.CNN, cortar_en=1)


if __name__ == "__main__":
    unittest.main()
