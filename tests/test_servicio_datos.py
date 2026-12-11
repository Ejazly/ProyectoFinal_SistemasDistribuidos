"""Pruebas de la base de datos central (servicio_datos/bd.py). No necesitan gRPC ni Docker."""
import hashlib
import importlib.util
import json
import os
import shutil
import sys
import tempfile
import unittest

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)

from servicio_datos.bd import BaseDatos  # noqa: E402


def _preparar():
    spec = importlib.util.spec_from_file_location("preparar_datos", os.path.join(RAIZ, "scripts", "preparar_datos.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestBaseDatos(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = tempfile.mkdtemp(prefix="datos_")
        _preparar().main(["--sintetico", "--n", "300", "--salida", cls.data])

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.data, ignore_errors=True)

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="bd_")
        self.bd = BaseDatos(os.path.join(self.tmp, "datos.db"))

    def tearDown(self):
        self.bd.cerrar()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_importa_una_sola_vez(self):
        self.assertTrue(self.bd.importar(self.data, log=lambda *_: None))
        self.assertFalse(self.bd.importar(self.data, log=lambda *_: None))   # misma versión: no reimporta
        r = self.bd.resumen()
        self.assertEqual(r["tablas"]["objetos"], 300)
        self.assertEqual(r["tablas"]["recortes"], 300)
        self.assertEqual(r["data_version"], "sintetico-v1")
        self.assertEqual(set(r["objetos_por_split"]), {"train", "val", "test"})

    def test_los_archivos_salen_identicos(self):
        self.bd.importar(self.data, log=lambda *_: None)
        for nombre in ("objetos.csv", "recortes.npy", "VERSION.json"):
            original = open(os.path.join(self.data, nombre), "rb").read()
            copia = b"".join(trozo for trozo, _ in self.bd.leer_archivo(nombre, trozo=4096))
            self.assertEqual(hashlib.sha256(copia).hexdigest(), hashlib.sha256(original).hexdigest(), nombre)
        with self.assertRaises(KeyError):
            list(self.bd.leer_archivo("no_existe.txt"))

    def test_checkpoint_viejo_no_pisa_uno_nuevo(self):
        self.assertTrue(self.bd.guardar_checkpoint("mlp-1", 3, "nodoA", b"epoca3"))
        self.assertTrue(self.bd.guardar_checkpoint("mlp-1", 5, "nodoB", b"epoca5"))
        self.assertFalse(self.bd.guardar_checkpoint("mlp-1", 4, "nodoA", b"epoca4"))   # nodo lento
        self.assertEqual(self.bd.obtener_checkpoint("mlp-1"), (5, "nodoB", b"epoca5"))
        self.assertIsNone(self.bd.obtener_checkpoint("cnn-x"))

    def test_resultado_unico(self):
        self.assertTrue(self.bd.guardar_resultado("cnn-1", json.dumps({"accuracy": 0.7}), "nodoA", "model.pt", b"m"))
        self.assertFalse(self.bd.guardar_resultado("cnn-1", json.dumps({"accuracy": 0.9}), "nodoB", "model.pt", b"m"))
        filas = self.bd.listar_resultados()
        self.assertEqual(len(filas), 1)
        self.assertEqual(json.loads(filas[0][1]), {"accuracy": 0.7})

    def test_nodos_por_equipo(self):
        self.bd.registrar_nodo("abc123", "Laptop de Axel", "x86_64")
        self.bd.registrar_nodo("abc123", "Laptop de Axel", "x86_64")
        self.bd.registrar_nodo("def456", "Mac de Johann", "aarch64")
        self.assertEqual(self.bd.resumen()["tablas"]["nodos"], 2)

    def test_el_estado_sobrevive_a_reabrir(self):
        self.bd.importar(self.data, log=lambda *_: None)
        self.bd.guardar_resultado("lineal-1", "{}", "n", "", b"")
        self.bd.cerrar()
        self.bd = BaseDatos(os.path.join(self.tmp, "datos.db"))
        self.assertEqual(self.bd.resumen()["tablas"]["resultados"], 1)
        self.assertFalse(self.bd.importar(self.data, log=lambda *_: None))


class TestClienteSinServicio(unittest.TestCase):
    """Sin DATA_SERVICE_ADDR, el cliente no hace nada y el sistema funciona como antes."""

    def test_funciones_inactivas(self):
        from common import servicio_datos as sd
        anterior = os.environ.pop("DATA_SERVICE_ADDR", None)
        try:
            d = tempfile.mkdtemp()
            self.assertFalse(sd.activo())
            self.assertFalse(sd.traer_checkpoint(d))
            self.assertFalse(sd.subir_checkpoint(d, 2))
            self.assertEqual(open(os.path.join(d, sd.ARCHIVO_EPOCA)).read(), "2")
            self.assertFalse(sd.guardar_resultado(d, {"rmse": 1}, d))
            shutil.rmtree(d)
        finally:
            if anterior is not None:
                os.environ["DATA_SERVICE_ADDR"] = anterior


class TestConsultasSQL(unittest.TestCase):
    """servicio_datos/sql.py: consultas de solo lectura y copia de la base."""

    def test_consulta_y_solo_lectura(self):
        import contextlib
        import io
        from servicio_datos import sql
        tmp = tempfile.mkdtemp(prefix="sql_")
        ruta = os.path.join(tmp, "datos.db")
        bd = BaseDatos(ruta)
        bd.guardar_resultado("mlp-x", '{"rmse": 1.5}', "nodo1", "", b"")
        bd.cerrar()
        sql.BASES["central"] = ruta
        salida = io.StringIO()
        with contextlib.redirect_stdout(salida):
            self.assertEqual(sql.main(["SELECT job_id, nodo FROM resultados"]), 0)
            self.assertEqual(sql.main(["DELETE FROM resultados"]), 1)     # no se puede escribir
            self.assertEqual(sql.main(["--copia", os.path.join(tmp, "copia.db")]), 0)
        self.assertIn("mlp-x", salida.getvalue())
        self.assertIn("readonly", salida.getvalue())
        self.assertTrue(os.path.exists(os.path.join(tmp, "copia.db")))
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
