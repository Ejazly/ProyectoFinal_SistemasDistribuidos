"""Identificador determinista de trabajos (idempotencia).

El mismo modelo + configuración + versión de datos + semilla siempre da el
mismo job_id. Lo usan el coordinador (al crear trabajos) y el nodo (para
nombrar la carpeta de resultados y de checkpoints).
"""
import hashlib
import json

MODELOS_VALIDOS = ("lineal", "mlp", "cnn")


def canonical_json(obj) -> str:
    """JSON con llaves ordenadas y sin espacios: el mismo dict siempre da el mismo texto."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def compute_job_id(model_type: str, config: dict, data_version: str, seed: int) -> str:
    payload = canonical_json({
        "model_type": model_type,
        "config": config,
        "data_version": data_version,
        "seed": int(seed),
    })
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return f"{model_type}-{digest}"
