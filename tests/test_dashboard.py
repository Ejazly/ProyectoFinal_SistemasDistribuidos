"""Pruebas del estado del dashboard (dashboard/estado.py). No necesitan gRPC."""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dashboard.estado import EstadoDashboard  # noqa: E402


class TestEstadoDashboard(unittest.TestCase):
    def test_caida_de_nodo_y_reasignacion_se_ven(self):
        e = EstadoDashboard()
        e.aplicar_evento("nodo_registrado", node_id="w1", payload={"slots": {"cnn": 1}})
        e.aplicar_evento("nodo_registrado", node_id="w2", payload={"slots": {"cnn": 1}})
        e.aplicar_evento("encolado", "cnn-1", payload={"modelo": "cnn"})
        e.aplicar_evento("asignado", "cnn-1", "w1", payload={"intento": 1, "modelo": "cnn"})
        e.aplicar_evento("progreso", "cnn-1", "w1", payload={"epoca": 3, "total": 10, "loss": 0.8})
        snap = e.instantanea()
        self.assertEqual(snap["conteo"]["corriendo"], 1)
        self.assertEqual([n["corriendo"] for n in snap["nodos"]], [["cnn-1"], []])

        e.aplicar_evento("nodo_caido", node_id="w1", payload={"trabajos": ["cnn-1"]})
        e.aplicar_evento("reasignado", "cnn-1", "w1", payload={"motivo": "nodo_caido", "intento": 1})
        e.aplicar_evento("asignado", "cnn-1", "w2", payload={"intento": 2, "modelo": "cnn"})
        snap = e.instantanea()
        nodos = {n["node_id"]: n for n in snap["nodos"]}
        self.assertFalse(nodos["w1"]["vivo"])
        self.assertEqual(nodos["w2"]["corriendo"], ["cnn-1"])
        self.assertEqual(snap["conteo"]["reasignados"], 1)
        textos = " ".join(x["texto"] for x in e.log_desde(0))
        self.assertIn("caído", textos)
        self.assertIn("pasa al nodo w2", textos)

        e.aplicar_evento("terminado", "cnn-1", "w2", payload={"metricas": {"accuracy": 0.9}, "segundos": 80})
        snap = e.instantanea()
        self.assertEqual(snap["conteo"]["terminado"], 1)
        self.assertEqual(snap["trabajos"][0]["metricas"], {"accuracy": 0.9})
        # línea de tiempo: el trabajo corrió en w1 (se cortó) y luego en w2 (terminó)
        segs = [(s["nodo"], s["final"]) for s in snap["segmentos"]]
        self.assertEqual(segs, [("w1", "cortado"), ("w2", "terminado")])
        self.assertFalse(snap["corriendo_aun"])

    def test_base_de_datos_y_equipos(self):
        e = EstadoDashboard()
        e.aplicar_evento("nodo_registrado", node_id="abc123def456", payload={})
        e.aplicar_bd({"data_version": "v1.0-mini", "tablas": {"objetos": 15072}, "nodos": [("abc123def456", "Laptop de Axel", "x86_64")]})
        snap = e.instantanea()
        self.assertTrue(snap["bd"]["conectada"])
        self.assertEqual(snap["nodos"][0]["equipo"], "Laptop de Axel")
        e.aplicar_bd(None)
        self.assertFalse(e.instantanea()["bd"]["conectada"])
        self.assertIn("no responde", " ".join(x["texto"] for x in e.log_desde(0)))

    def test_instantanea_repetida_no_duplica_segmentos(self):
        e = EstadoDashboard()
        for _ in range(2):   # el dashboard se reconecta y recibe la misma "foto"
            e.aplicar_evento("asignado", "mlp-1", "w1", payload={"instantanea": True, "intento": 1, "modelo": "mlp",
                                                                 "inicio_ms": 1000})
        self.assertEqual(len(e.instantanea()["segmentos"]), 1)

    def test_getstatus_corrige_eventos_perdidos(self):
        e = EstadoDashboard()
        e.aplicar_status([{"job_id": "mlp-1", "model_type": "mlp", "state": "terminado", "node_id": "w1",
                           "attempts": 2, "reassigned": 1, "metrics_json": '{"rmse": 3.2}'}])
        t = e.instantanea()["trabajos"][0]
        self.assertEqual((t["estado"], t["reasignado"], t["metricas"]["rmse"]), ("terminado", 1, 3.2))

    def test_payload_en_texto_json(self):
        e = EstadoDashboard()
        e.aplicar_evento("grid_terminado", payload='{"envio": "x", "modelo": "lineal", "criterio": "rmse_val",'
                                                   ' "mejor": {"job_id": "lineal-1", "valor": 2.0}}')
        self.assertEqual(e.instantanea()["grids"][0]["mejor"]["job_id"], "lineal-1")


if __name__ == "__main__":
    unittest.main()
