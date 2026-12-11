"""Bus de eventos para StreamEvents (dashboard y scripts).

Cada suscriptor tiene su propia cola ACOTADA (patrón Bulkhead): si un dashboard se
queda atrás o se cuelga y su cola se llena, se le desconecta. Así un cliente lento
nunca bloquea al coordinador ni le llena la memoria.
"""
import collections
import json
import math
import threading
import time


def limpiar(valor):
    """NaN/inf -> None, para que el JSON sea válido en el navegador."""
    if isinstance(valor, float) and not math.isfinite(valor):
        return None
    if isinstance(valor, dict):
        return {k: limpiar(v) for k, v in valor.items()}
    if isinstance(valor, (list, tuple)):
        return [limpiar(v) for v in valor]
    return valor


def crear_evento(tipo, job_id="", node_id="", **payload):
    return {"type": tipo, "job_id": job_id or "", "node_id": node_id or "",
            "payload_json": json.dumps(limpiar(payload), ensure_ascii=False),
            "ts_ms": int(time.time() * 1000)}


class Suscriptor:
    def __init__(self, maximo):
        self._cola = collections.deque()
        self._max = maximo
        self._cond = threading.Condition()
        self.cerrado = False

    def poner(self, ev) -> bool:
        with self._cond:
            if self.cerrado:
                return False
            if len(self._cola) >= self._max:
                self.cerrado = True        # demasiado lento: se le corta
                self._cond.notify_all()
                return False
            self._cola.append(ev)
            self._cond.notify()
            return True

    def siguiente(self, timeout=1.0):
        """Siguiente evento, o None si no llegó nada en `timeout` segundos."""
        with self._cond:
            if not self._cola and not self.cerrado:
                self._cond.wait(timeout)
            if self._cola:
                return self._cola.popleft()
            return None


class Bus:
    def __init__(self, max_cola_suscriptor=1000):
        self._subs = []
        self._lock = threading.Lock()
        self._max = max_cola_suscriptor

    def suscribir(self) -> Suscriptor:
        s = Suscriptor(self._max)
        with self._lock:
            self._subs.append(s)
        return s

    def desuscribir(self, s):
        with self._lock:
            if s in self._subs:
                self._subs.remove(s)

    def publicar(self, ev):
        with self._lock:
            subs = list(self._subs)
        for s in subs:
            if not s.poner(ev):
                self.desuscribir(s)

    def suscriptores(self):
        with self._lock:
            return len(self._subs)
