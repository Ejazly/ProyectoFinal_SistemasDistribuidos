"""Health check del nodo: GET /health responde 200 si el nodo está listo, 503 si no.

Docker usa este endpoint en el HEALTHCHECK de la imagen. "Listo" significa:
los datos preparados están en /data y el nodo ya se registró con el coordinador.
"""
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

log = logging.getLogger("health")


class HealthState:
    def __init__(self):
        self._lock = threading.Lock()
        self.data_ok = False
        self.registered = False
        self.info = {}

    @property
    def ready(self):
        with self._lock:
            return self.data_ok and self.registered

    def update(self, **kw):
        with self._lock:
            for k, v in kw.items():
                setattr(self, k, v)

    def snapshot(self):
        with self._lock:
            return {"ready": self.data_ok and self.registered, "data_ok": self.data_ok,
                    "registered": self.registered, **self.info}


def start_health_server(state: HealthState, port: int):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            if self.path.rstrip("/") != "/health":
                self.send_response(404)
                self.end_headers()
                return
            snap = state.snapshot()
            body = json.dumps(snap).encode()
            self.send_response(200 if snap["ready"] else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # silenciar el log de cada petición
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="health", daemon=True).start()
    log.info("health check en :%d/health", port)
    return server
