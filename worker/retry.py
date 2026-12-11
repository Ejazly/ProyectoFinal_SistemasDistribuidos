"""Patrón Retry con backoff exponencial y jitter.

Solo se reintentan errores pasajeros (el coordinador no responde, se venció el
plazo de la llamada, etc.). Es seguro reintentar porque los trabajos son
idempotentes: el coordinador descarta resultados repetidos por job_id.
"""
import logging
import random
import time

log = logging.getLogger("retry")

# Códigos de gRPC que indican una falla pasajera.
RETRYABLE_CODES = {"UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED", "ABORTED"}


def is_retryable_grpc_error(exc: BaseException) -> bool:
    code = getattr(exc, "code", None)
    if not callable(code):
        return False
    try:
        return code().name in RETRYABLE_CODES
    except Exception:
        return False


def backoff_delay(attempt: int, base: float, cap: float, rng=random) -> float:
    """Espera antes del reintento número `attempt` (0, 1, 2...).

    "Full jitter": un valor al azar entre 0 y min(cap, base * 2^attempt).
    Así varios nodos que fallaron al mismo tiempo no reintentan todos juntos.
    """
    return rng.uniform(0, min(cap, base * (2 ** attempt)))


def call_with_retry(fn, *, max_attempts=5, base=0.5, cap=8.0,
                    is_retryable=is_retryable_grpc_error, sleep=time.sleep,
                    rng=random, what="llamada"):
    """Llama a fn(); si falla con un error pasajero, espera y reintenta.

    Lanza la última excepción si se agotan los intentos o si el error no es pasajero.
    """
    last_exc = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if not is_retryable(exc) or attempt == max_attempts - 1:
                raise
            delay = backoff_delay(attempt, base, cap, rng)
            log.warning("%s falló (%s); intento %d/%d, reintento en %.2fs",
                        what, _describe(exc), attempt + 1, max_attempts, delay)
            sleep(delay)
    raise last_exc  # no debería llegar aquí


def _describe(exc):
    code = getattr(exc, "code", None)
    if callable(code):
        try:
            return code().name
        except Exception:
            pass
    return type(exc).__name__
