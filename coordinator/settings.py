"""Configuración del coordinador, leída de variables de entorno (las pone docker-compose)."""
import os
from dataclasses import dataclass, field


def _int(nombre, defecto):
    return int(os.environ.get(nombre, defecto))


def _float(nombre, defecto):
    return float(os.environ.get(nombre, defecto))


@dataclass
class Settings:
    port: int = field(default_factory=lambda: _int("PORT", 50051))
    db_path: str = field(default_factory=lambda: os.environ.get("DB_PATH", "/state/coordinador.db"))
    data_version: str = field(default_factory=lambda: os.environ.get("DATA_VERSION", "v1.0-mini"))

    # Heartbeat: el nodo late cada HEARTBEAT_INTERVAL_S; con MISSED_HEARTBEATS sin latir, está caído.
    heartbeat_interval_s: float = field(default_factory=lambda: _float("HEARTBEAT_INTERVAL_S", 2))
    missed_heartbeats: int = field(default_factory=lambda: _int("MISSED_HEARTBEATS", 3))

    # Reintentos de un trabajo antes de marcarlo como fallido.
    max_attempts: int = field(default_factory=lambda: _int("MAX_ATTEMPTS", 3))

    # Plazo por modelo (se manda al nodo en JobAssignment.timeout_s).
    timeouts: dict = field(default_factory=lambda: {
        "lineal": _int("TIMEOUT_LINEAL_S", 120),
        "mlp": _int("TIMEOUT_MLP_S", 900),
        "cnn": _int("TIMEOUT_CNN_S", 1800),
    })
    # Margen extra antes de que el MONITOR reasigne por timeout (el nodo corta primero).
    timeout_gracia_s: float = field(default_factory=lambda: _float("TIMEOUT_GRACIA_S", 30))
    # Tras reiniciar, cuánto esperar a que los nodos se re-registren antes de reencolar
    # los trabajos que estaban "corriendo".
    gracia_reinicio_s: float = field(default_factory=lambda: _float("GRACIA_REINICIO_S", 15))

    # Circuit breaker por nodo.
    breaker_fallas: int = field(default_factory=lambda: _int("BREAKER_FALLAS", 3))
    breaker_espera_s: float = field(default_factory=lambda: _float("BREAKER_ESPERA_S", 60))

    # Política de despacho: "lpt" (pesados primero) o "fifo" (orden de llegada).
    despacho: str = field(default_factory=lambda: os.environ.get("DESPACHO", "lpt").strip().lower())

    # Bulkhead del lado del coordinador: eventos máximos encolados por suscriptor de StreamEvents.
    max_cola_suscriptor: int = field(default_factory=lambda: _int("MAX_COLA_SUSCRIPTOR", 1000))

    # Latidos seguidos en los que un nodo no reporta un trabajo que tiene asignado
    # para considerarlo huérfano.
    latidos_huerfano: int = field(default_factory=lambda: _int("LATIDOS_HUERFANO", 2))

    @property
    def limite_silencio_s(self) -> float:
        return self.heartbeat_interval_s * self.missed_heartbeats
