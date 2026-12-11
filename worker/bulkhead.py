"""Patrón Bulkhead: limita cuántos trabajos corre el nodo a la vez, por modelo.

Ejemplo: hasta 4 regresiones lineales juntas, pero una sola CNN, para que un
trabajo pesado no deje sin CPU ni memoria a los demás ni tire al nodo.
"""
import threading


class Bulkhead:
    def __init__(self, limits: dict, max_total: int):
        self._limits = dict(limits)
        self._max_total = max_total
        self._running = {m: 0 for m in limits}
        self._lock = threading.Lock()

    def try_acquire(self, model_type: str) -> bool:
        with self._lock:
            if model_type not in self._limits:
                return False
            if self._running[model_type] >= self._limits[model_type]:
                return False
            if sum(self._running.values()) >= self._max_total:
                return False
            self._running[model_type] += 1
            return True

    def release(self, model_type: str) -> None:
        with self._lock:
            if self._running.get(model_type, 0) > 0:
                self._running[model_type] -= 1

    def free_slots(self) -> dict:
        """Cuántos trabajos más de cada tipo se pueden aceptar ahora."""
        with self._lock:
            total_free = self._max_total - sum(self._running.values())
            return {m: max(0, min(self._limits[m] - self._running[m], total_free))
                    for m in self._limits}

    def running(self) -> dict:
        with self._lock:
            return dict(self._running)
