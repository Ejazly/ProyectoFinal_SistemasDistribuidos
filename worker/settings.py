"""Configuración del nodo, leída de variables de entorno (las pone docker-compose)."""
import os
import socket
from dataclasses import dataclass, field


def _int(name, default):
    return int(os.environ.get(name, default))


def _float(name, default):
    return float(os.environ.get(name, default))


def _bool(name, default):
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "si", "sí", "yes")


@dataclass
class Settings:
    node_id: str = field(default_factory=lambda: os.environ.get("NODE_ID") or socket.gethostname())
    coordinator_addr: str = field(default_factory=lambda: os.environ.get("COORDINATOR_ADDR", "localhost:50051"))

    data_dir: str = field(default_factory=lambda: os.environ.get("DATA_DIR", "/data"))
    results_dir: str = field(default_factory=lambda: os.environ.get("RESULTS_DIR", "/results"))
    checkpoint_dir: str = field(default_factory=lambda: os.environ.get("CHECKPOINT_DIR", "/checkpoints"))
    required_data_files: tuple = field(default_factory=lambda: tuple(
        f for f in os.environ.get("REQUIRED_DATA_FILES", "objetos.csv,recortes.npy").split(",") if f))

    # Bulkhead: cuántos trabajos de cada modelo a la vez, y cuántos en total.
    slots: dict = field(default_factory=lambda: {
        "lineal": _int("SLOTS_LINEAL", 4),
        "mlp": _int("SLOTS_MLP", 2),
        "cnn": _int("SLOTS_CNN", 1),
    })
    max_concurrent: int = field(default_factory=lambda: _int("MAX_CONCURRENT", 4))

    # Plazos por defecto (si el coordinador no manda timeout_s).
    default_timeouts: dict = field(default_factory=lambda: {
        "lineal": _int("TIMEOUT_LINEAL_S", 120),
        "mlp": _int("TIMEOUT_MLP_S", 900),
        "cnn": _int("TIMEOUT_CNN_S", 2400),
    })

    # Antigüedad a partir de la cual una carpeta temporal de otro nodo se considera huérfana.
    # Por defecto, el doble del plazo más largo (CNN).
    tmp_max_age_s: float = field(default_factory=lambda: _float(
        "TMP_MAX_AGE_S", 2 * max(_int("TIMEOUT_LINEAL_S", 120), _int("TIMEOUT_MLP_S", 900),
                                 _int("TIMEOUT_CNN_S", 2400))))

    heartbeat_interval_s: float = field(default_factory=lambda: _float("HEARTBEAT_INTERVAL_S", 2.0))
    poll_interval_s: float = field(default_factory=lambda: _float("POLL_INTERVAL_S", 1.0))
    call_timeout_s: float = field(default_factory=lambda: _float("CALL_TIMEOUT_S", 5.0))

    # Retry con backoff
    retry_max_attempts: int = field(default_factory=lambda: _int("RETRY_MAX_ATTEMPTS", 5))
    retry_base_s: float = field(default_factory=lambda: _float("RETRY_BASE_S", 0.5))
    retry_cap_s: float = field(default_factory=lambda: _float("RETRY_CAP_S", 8.0))

    health_port: int = field(default_factory=lambda: _int("HEALTH_PORT", 8080))

    # Mientras Persona 3 termina lineal.py / mlp.py / cnn.py, se usa un pipeline falso.
    fake_pipelines: bool = field(default_factory=lambda: _bool("FAKE_PIPELINES", False))
