"""Pruebas del coordinador real (coordinator/nucleo.py). No necesitan gRPC ni Docker.

Se usa un reloj falso para simular el paso del tiempo (caídas, plazos, reinicios).
Correr desde la carpeta del proyecto:  python -m unittest discover -s tests -v
"""
import json
import logging
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.job_id import compute_job_id  # noqa: E402
from common.lotes import ErrorValidacion, cargar_lote, expandir_lote, normalizar_numeros  # noqa: E402
from coordinator.breaker import ABIERTO, CERRADO, MEDIO_ABIERTO  # noqa: E402
from coordinator.eventos import Bus  # noqa: E402
from coordinator.nucleo import Coordinador  # noqa: E402
from coordinator.settings import Settings  # noqa: E402
from coordinator.store import Store  # noqa: E402

logging.disable(logging.CRITICAL)   # los logs del coordinador ensucian la salida de las pruebas
RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SLOTS = {"lineal": 4, "mlp": 2, "cnn": 1}


class Reloj:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def avanzar(self, s):
        self.t += s


def cfg(**kw):
    c = Settings()
    c.heartbeat_interval_s, c.missed_heartbeats, c.max_attempts = 2, 3, 3
    c.timeouts = {"lineal": 120, "mlp": 900, "cnn": 1800}
    c.timeout_gracia_s, c.gracia_reinicio_s = 30, 15
    c.breaker_fallas, c.breaker_espera_s = 3, 60
    c.despacho, c.data_version, c.latidos_huerfano = "lpt", "v1.0-mini", 2
    for k, v in kw.items():
        setattr(c, k, v)
    return c


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "coord.db")
        self.reloj = Reloj()
        self.cfg = cfg()
        self.c = self.nuevo()

    def tearDown(self):
        self.c.store.close()
        self.tmp.cleanup()

    def nuevo(self):
        c = Coordinador(self.cfg, Store(self.db), Bus(), reloj=self.reloj)
        c.restaurar()
        return c

    def reiniciar(self):
        """Simula que el coordinador se cae y vuelve a arrancar con el mismo archivo."""
        self.c.store.close()
        self.c = self.nuevo()

    def enviar(self, modelo="mlp", config=None, grid="", seed=42):
        return self.c.enviar(modelo, json.dumps(config or {"capas": [8], "epochs": 2}), grid, seed, "v1.0-mini")

    def estado(self, jid):
        return self.c.estado([jid])[0]


class TestNormalizacionYGrid(Base):
    def test_uno_y_uno_punto_cero_dan_el_mismo_job_id(self):
        a = self.c.enviar("lineal", '{"regularizacion":"ridge","alpha":1}', "", 42, "v1.0-mini")
        b = self.c.enviar("lineal", '{"regularizacion":"ridge","alpha":1.0}', "", 42, "v1.0-mini")
        self.assertEqual(a, b)
        self.assertEqual(normalizar_numeros({"a": [1.0, 2.5, True]}), {"a": [1, 2.5, True]})
        # Sin normalizar, el hash SÍ distingue 1 de 1.0 (el problema que encontramos).
        self.assertNotEqual(compute_job_id("lineal", {"alpha": 1}, "v", 1),
                            compute_job_id("lineal", {"alpha": 1.0}, "v", 1))

    def test_modelo_invalido_es_invalid_argument(self):
        with self.assertRaises(ErrorValidacion):
            self.c.enviar("svm", "{}", "", 1, "v1.0-mini")
        with self.assertRaises(ErrorValidacion):
            self.c.enviar("mlp", "no es json", "", 1, "v1.0-mini")
        with self.assertRaises(ErrorValidacion):
            self.c.enviar("mlp", "{}", '{"lr": []}', 1, "v1.0-mini")

    def test_grid_expande_producto_cartesiano(self):
        ids = self.c.enviar("cnn", '{"epochs":10,"batch_size":64}',
                            '{"filtros":[16,32],"lr":[0.001,0.01],"img":[32,64]}', 42, "v1.0-mini")
        self.assertEqual(len(ids), 8)
        self.assertEqual(len(set(ids)), 8)

    def test_lote_de_referencia_da_los_34_job_id_de_la_bitacora(self):
        trabajos = expandir_lote(cargar_lote(os.path.join(RAIZ, "experimentos", "referencia.json")))
        self.assertEqual(len(trabajos), 34)
        ids = {t["id_ref"]: t["job_id"] for t in trabajos}
        self.assertEqual(ids["R-01"], "lineal-fc2369c6c57f4938")
        self.assertEqual(ids["R-03"], "lineal-1089e7fed6285bdc")
        self.assertEqual(ids["R-17"], "mlp-b04afe1034070120")
        self.assertEqual(ids["R-34"], "cnn-51da45a11b6d3b45")
        self.assertEqual(sum(t["model_type"] == "mlp" for t in trabajos), 18)


class TestIdempotencia(Base):
    def test_envio_repetido_no_encola_dos_veces(self):
        a = self.enviar()
        b = self.enviar()
        self.assertEqual(a, b)
        self.assertEqual(len(self.c.estado()), 1)

    def test_resultado_unico(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.assertEqual(self.c.pedir_trabajo("n1", SLOTS)["job_id"], jid)
        ok, _ = self.c.resultado("n1", jid, True, '{"rmse": 1.5}', "/results/x", 3.0)
        self.assertTrue(ok)
        ok2, msg = self.c.resultado("n1", jid, True, '{"rmse": 9.9}', "/results/x", 3.0)
        self.assertFalse(ok2)
        self.assertIn("duplicado", msg)
        self.assertEqual(json.loads(self.estado(jid)["metrics_json"]), {"rmse": 1.5})

    def test_reenviar_un_trabajo_terminado_no_lo_vuelve_a_correr(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.c.resultado("n1", jid, True, '{"rmse": 1}', "", 1)
        self.enviar()
        self.assertEqual(self.estado(jid)["state"], "terminado")
        self.assertIsNone(self.c.pedir_trabajo("n1", SLOTS))

    def test_fallido_se_reactiva_al_reenviar(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.c.resultado("n1", jid, False, error="config mala", retryable=False)
        self.assertEqual(self.estado(jid)["state"], "fallido")
        self.enviar()
        self.assertEqual(self.estado(jid)["state"], "pendiente")


class TestDespacho(Base):
    def test_respeta_free_slots(self):
        self.enviar("cnn", {"epochs": 1})
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.assertIsNone(self.c.pedir_trabajo("n1", {"lineal": 4, "mlp": 2, "cnn": 0}))
        self.assertIsNotNone(self.c.pedir_trabajo("n1", {"lineal": 0, "mlp": 0, "cnn": 1}))

    def test_lpt_pesados_primero_y_fifo_por_llegada(self):
        self.enviar("lineal", {"alpha": 1})
        self.enviar("mlp", {"capas": [8]})
        self.enviar("cnn", {"filtros": 8})
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        orden = [self.c.pedir_trabajo("n1", SLOTS)["model_type"] for _ in range(3)]
        self.assertEqual(orden, ["cnn", "mlp", "lineal"])
        self.cfg.despacho = "fifo"
        self.enviar("lineal", {"alpha": 2})
        self.enviar("cnn", {"filtros": 9})
        self.assertEqual(self.c.pedir_trabajo("n1", SLOTS)["model_type"], "lineal")

    def test_nodo_no_listo_o_desconocido_no_recibe(self):
        self.enviar()
        self.assertIsNone(self.c.pedir_trabajo("fantasma", SLOTS))
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.latido("n1", [], ready=False)
        self.assertIsNone(self.c.pedir_trabajo("n1", SLOTS))


class TestFallas(Base):
    def test_nodo_caido_devuelve_sus_trabajos_y_otro_nodo_los_toma(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.registrar_nodo("n2", 2, 3000, SLOTS)
        self.assertEqual(self.c.pedir_trabajo("n1", SLOTS)["job_id"], jid)
        for _ in range(4):                       # n2 sigue latiendo, n1 no
            self.reloj.avanzar(2)
            self.c.latido("n2", [], True)
        self.c.revisar()
        t = self.estado(jid)
        self.assertEqual((t["state"], t["reassigned"]), ("pendiente", 1))
        self.assertFalse(self.c.latido("n1", [], True))   # known=False -> debe re-registrarse
        a = self.c.pedir_trabajo("n2", SLOTS)
        self.assertEqual((a["job_id"], a["attempt"]), (jid, 2))

    def test_fallo_tardio_de_un_nodo_viejo_se_ignora(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.registrar_nodo("n2", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.reloj.avanzar(10)
        self.c.latido("n2", [], True)
        self.c.revisar()
        self.c.pedir_trabajo("n2", SLOTS)
        ok, _ = self.c.resultado("n1", jid, False, error="boom")
        self.assertFalse(ok)
        self.assertEqual(self.estado(jid)["state"], "corriendo")
        # pero un ÉXITO tardío del nodo viejo sí cuenta (mismo resultado por la semilla)
        ok, _ = self.c.resultado("n1", jid, True, '{"rmse": 1}', "", 1)
        self.assertTrue(ok)
        ok, _ = self.c.resultado("n2", jid, True, '{"rmse": 1}', "", 1)
        self.assertFalse(ok)

    def test_timeout_reasigna_y_max_attempts_marca_fallido(self):
        [jid] = self.enviar("lineal", {"alpha": 1})
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        for intento in (1, 2, 3):
            a = self.c.pedir_trabajo("n1", SLOTS)
            self.assertEqual(a["attempt"], intento)
            self.assertEqual(a["timeout_s"], 120)
            self.c.resultado("n1", jid, False, error="timeout de 120s", retryable=True)
            # el breaker se abre al tercer fallo; se fuerza a cerrarlo para seguir probando intentos
            self.c.nodos["n1"].breaker.exito()
        t = self.estado(jid)
        self.assertEqual(t["state"], "fallido")
        self.assertEqual(t["attempts"], 3)

    def test_monitor_detecta_plazo_vencido_aunque_el_nodo_siga_vivo(self):
        [jid] = self.enviar("lineal", {"alpha": 1})
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        for _ in range(80):                       # 160 s > 120 + 30
            self.reloj.avanzar(2)
            self.c.latido("n1", [jid], True)
        self.c.revisar()
        self.assertEqual(self.estado(jid)["state"], "pendiente")

    def test_error_no_reintentable_va_directo_a_fallido(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.c.resultado("n1", jid, False, error="Configuración inválida", retryable=False)
        t = self.estado(jid)
        self.assertEqual((t["state"], t["attempts"]), ("fallido", 1))
        self.assertEqual(self.c.nodos["n1"].breaker.estado, CERRADO)   # no es culpa del nodo

    def test_trabajo_huerfano_vuelve_a_la_cola(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)      # la respuesta "se pierde": el nodo nunca lo corre
        for _ in range(4):
            self.reloj.avanzar(2)
            self.c.latido("n1", [], True)
        self.assertEqual(self.estado(jid)["state"], "pendiente")


class TestCircuitBreaker(Base):
    def test_abre_tras_tres_fallos_y_prueba_despues(self):
        for i in range(5):
            self.enviar("lineal", {"alpha": i + 1})
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        for _ in range(3):
            a = self.c.pedir_trabajo("n1", SLOTS)
            self.c.resultado("n1", a["job_id"], False, error="sin memoria", retryable=True)
        self.assertEqual(self.c.nodos["n1"].breaker.estado, ABIERTO)
        self.assertIsNone(self.c.pedir_trabajo("n1", SLOTS))
        self.reloj.avanzar(61)
        self.c.latido("n1", [], True)
        a = self.c.pedir_trabajo("n1", SLOTS)                  # medio abierto: 1 de prueba
        self.assertIsNotNone(a)
        self.assertEqual(self.c.nodos["n1"].breaker.estado, MEDIO_ABIERTO)
        self.assertIsNone(self.c.pedir_trabajo("n1", SLOTS))   # solo una prueba a la vez
        self.c.resultado("n1", a["job_id"], True, '{"rmse": 1}', "", 1)
        self.assertEqual(self.c.nodos["n1"].breaker.estado, CERRADO)


class TestPersistencia(Base):
    def test_el_estado_sobrevive_a_un_reinicio(self):
        ids = self.c.enviar("lineal", '{"normalizar":true}', '{"alpha":[0.1,1,10]}', 42, "v1.0-mini")
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        a = self.c.pedir_trabajo("n1", SLOTS)
        self.c.resultado("n1", a["job_id"], True, '{"rmse": 2.0, "rmse_val": 2.1}', "/results/a", 1.2)
        self.c.pedir_trabajo("n1", SLOTS)
        antes = {t["job_id"]: (t["state"], t["metrics_json"]) for t in self.c.estado()}
        self.reiniciar()
        despues = {t["job_id"]: (t["state"], t["metrics_json"]) for t in self.c.estado()}
        self.assertEqual(antes, despues)
        self.assertEqual(len(despues), len(ids))

    def test_tras_reinicio_el_nodo_se_reregistra_y_conserva_su_trabajo(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.reiniciar()
        self.assertFalse(self.c.latido("n1", [jid], True))      # known=False
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)              # re-registro automático
        for _ in range(12):                                      # pasa la gracia de 15 s
            self.reloj.avanzar(2)
            self.assertTrue(self.c.latido("n1", [jid], True))
            self.c.revisar()
        t = self.estado(jid)
        self.assertEqual((t["state"], t["node_id"], t["reassigned"]), ("corriendo", "n1", 0))
        ok, _ = self.c.resultado("n1", jid, True, '{"rmse": 1}', "", 1)   # desde el outbox
        self.assertTrue(ok)

    def test_tras_reinicio_si_el_nodo_no_vuelve_se_reencola(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.reiniciar()
        self.reloj.avanzar(10)
        self.c.revisar()
        self.assertEqual(self.estado(jid)["state"], "corriendo")  # todavía en la gracia
        self.reloj.avanzar(10)
        self.c.revisar()
        t = self.estado(jid)
        self.assertEqual((t["state"], t["reassigned"]), ("pendiente", 1))


class TestEventos(Base):
    def test_eventos_y_grid_terminado(self):
        sub = self.c.bus.suscribir()
        ids = self.c.enviar("lineal", '{"normalizar":true}', '{"alpha":[0.1,1]}', 42, "v1.0-mini")
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        for valor in (3.0, 2.0):
            a = self.c.pedir_trabajo("n1", SLOTS)
            self.c.progreso("n1", a["job_id"], 1, 1, 0.5)
            self.c.resultado("n1", a["job_id"], True, json.dumps({"rmse": valor, "rmse_val": valor}), "", 1)
        tipos = []
        while (ev := sub.siguiente(timeout=0)) is not None:
            tipos.append(ev)
        nombres = [e["type"] for e in tipos]
        for esperado in ("encolado", "nodo_registrado", "asignado", "progreso", "terminado", "grid_terminado"):
            self.assertIn(esperado, nombres)
        grid = [e for e in tipos if e["type"] == "grid_terminado"][0]
        self.assertEqual(json.loads(grid["payload_json"])["mejor"]["job_id"], ids[1])

    def test_suscriptor_lento_se_corta_sin_bloquear(self):
        self.c.bus._max = 3
        sub = self.c.bus.suscribir()
        for i in range(10):
            self.enviar("lineal", {"alpha": i + 1})
        self.assertTrue(sub.cerrado)
        self.assertEqual(self.c.bus.suscriptores(), 0)

    def test_nan_en_metricas_se_guarda_como_null(self):
        [jid] = self.enviar()
        self.c.registrar_nodo("n1", 2, 3000, SLOTS)
        self.c.pedir_trabajo("n1", SLOTS)
        self.c.resultado("n1", jid, True, '{"rmse": NaN}', "", 1)
        self.assertEqual(json.loads(self.estado(jid)["metrics_json"]), {"rmse": None})


if __name__ == "__main__":
    unittest.main()
