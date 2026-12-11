"""Dashboard en tiempo real (punto extra). Corre en su PROPIO contenedor.

Muestra los nodos agrupados por computadora, una línea de tiempo por nodo (qué corrió
cada uno y cuándo), la cola, el avance de cada entrenamiento y la base de datos central.

- Un hilo se suscribe a StreamEvents (gRPC streaming) del coordinador; si se corta,
  reintenta con backoff + jitter.
- Otro hilo llama a GetStatus cada 5 s para corregir cualquier evento perdido.
- Un servidor HTTP (biblioteca estándar) sirve la página y empuja los cambios al
  navegador con Server-Sent Events (/api/eventos): se actualiza solo, sin recargar.

Aislamiento (Bulkhead): contenedor propio con límites de CPU/memoria, y como mucho
MAX_CLIENTES navegadores a la vez. Si el dashboard se cae o se satura, el
coordinador sigue repartiendo trabajos como si nada.
"""
import json
import logging
import os
import random
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, RAIZ)
from dashboard.estado import EstadoDashboard  # noqa: E402

logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s [dashboard] %(message)s")
log = logging.getLogger("dashboard")

COORDINADOR = os.environ.get("COORDINATOR_ADDR", "coordinator:50051")
BASE_DATOS = os.environ.get("DATA_SERVICE_ADDR", "")
PUERTO = int(os.environ.get("PORT", 8000))
MAX_CLIENTES = int(os.environ.get("MAX_CLIENTES", 20))
ESTATICOS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

ESTADO = EstadoDashboard()
_clientes = threading.BoundedSemaphore(MAX_CLIENTES)


# ---------------------------------------------------------------- gRPC
def escuchar_eventos(detener):
    import grpc
    import pipeline_pb2 as pb
    import pipeline_pb2_grpc as pb_grpc
    intento = 0
    while not detener.is_set():
        canal = grpc.insecure_channel(COORDINADOR)
        try:
            grpc.channel_ready_future(canal).result(timeout=5)
            stub = pb_grpc.CoordinatorStub(canal)
            ESTADO.set_conectado(True)
            intento = 0
            for ev in stub.StreamEvents(pb.EventsRequest()):
                ESTADO.aplicar_evento(ev.type, ev.job_id, ev.node_id, ev.payload_json, ev.ts_ms)
                if detener.is_set():
                    break
        except (grpc.RpcError, grpc.FutureTimeoutError) as exc:
            log.warning("sin flujo de eventos (%s)", getattr(exc, "code", lambda: type(exc).__name__)())
        finally:
            canal.close()
        ESTADO.set_conectado(False)
        espera = random.uniform(0, min(10.0, 0.5 * 2 ** intento))
        intento += 1
        detener.wait(espera)


def consultar_estado(detener, cada_s=5.0):
    import grpc
    import pipeline_pb2 as pb
    import pipeline_pb2_grpc as pb_grpc
    stub = pb_grpc.CoordinatorStub(grpc.insecure_channel(COORDINADOR))
    while not detener.wait(cada_s):
        try:
            st = stub.GetStatus(pb.StatusRequest(), timeout=4)
            ESTADO.aplicar_status([{"job_id": j.job_id, "model_type": j.model_type, "state": j.state,
                                    "node_id": j.node_id, "attempts": j.attempts, "reassigned": j.reassigned,
                                    "metrics_json": j.metrics_json} for j in st.jobs])
        except grpc.RpcError:
            pass


def consultar_bd(detener, cada_s=5.0):
    """Cada 5 s pide el resumen de la base de datos central (tablas, conteos, nodos por equipo)."""
    if not BASE_DATOS:
        return
    import grpc
    import datos_pb2 as pbd
    import datos_pb2_grpc as pbd_grpc
    stub = pbd_grpc.DatosStub(grpc.insecure_channel(BASE_DATOS))
    while True:
        try:
            r = stub.Resumen(pbd.Vacio(), timeout=4)
            ESTADO.aplicar_bd({"data_version": r.data_version, "tablas": {t.tabla: t.filas for t in r.tablas},
                               "objetos_por_split": dict(r.objetos_por_split),
                               "recortes_por_grupo": dict(r.recortes_por_grupo), "bytes_total": r.bytes_total,
                               "nodos": [(n.nodo, n.equipo, n.plataforma) for n in r.nodos], "ruta": r.ruta,
                               "direccion": BASE_DATOS})
        except grpc.RpcError:
            ESTADO.aplicar_bd(None)
        if detener.wait(cada_s):
            return


# ---------------------------------------------------------------- HTTP
class Manejador(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _enviar(self, codigo, cuerpo, tipo):
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(cuerpo)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(cuerpo)

    def do_GET(self):  # noqa: N802
        ruta = self.path.split("?")[0]
        if ruta in ("/", "/index.html"):
            with open(os.path.join(ESTATICOS, "index.html"), "rb") as f:
                self._enviar(200, f.read(), "text/html; charset=utf-8")
        elif ruta == "/api/estado":
            datos = ESTADO.instantanea()
            datos["log"] = ESTADO.log_desde(0)
            self._enviar(200, json.dumps(datos).encode(), "application/json")
        elif ruta == "/api/eventos":
            self._sse()
        elif ruta == "/health":
            self._enviar(200, b'{"ok": true}', "application/json")
        else:
            self._enviar(404, b"no encontrado", "text/plain")

    def _sse(self):
        if not _clientes.acquire(blocking=False):
            self._enviar(503, b"demasiados clientes", "text/plain")
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            version, seq, ultimo_ping = -1, 0, time.time()
            while True:
                datos = ESTADO.instantanea()
                if datos["version"] != version:
                    version = datos["version"]
                    self._evento("estado", datos)
                nuevos = ESTADO.log_desde(seq)
                if nuevos:
                    seq = nuevos[-1]["seq"]
                    self._evento("log", nuevos)
                if time.time() - ultimo_ping > 15:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    ultimo_ping = time.time()
                time.sleep(0.5)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass                                   # el navegador cerró la pestaña
        finally:
            _clientes.release()

    def _evento(self, nombre, datos):
        self.wfile.write(f"event: {nombre}\ndata: {json.dumps(datos)}\n\n".encode())
        self.wfile.flush()


def main():
    detener = threading.Event()
    threading.Thread(target=escuchar_eventos, args=(detener,), name="eventos", daemon=True).start()
    threading.Thread(target=consultar_estado, args=(detener,), name="estado", daemon=True).start()
    threading.Thread(target=consultar_bd, args=(detener,), name="bd", daemon=True).start()
    servidor = ThreadingHTTPServer(("0.0.0.0", PUERTO), Manejador)
    servidor.daemon_threads = True
    log.info("dashboard en http://0.0.0.0:%d (coordinador %s)", PUERTO, COORDINADOR)
    try:
        servidor.serve_forever()
    finally:
        detener.set()


if __name__ == "__main__":
    main()
