"""Escritura atómica de resultados (idempotencia).

El nodo entrena dentro de una carpeta temporal y, al terminar, la renombra a
/results/<job_id>. Renombrar es atómico: nadie puede leer un resultado a medias.
Si la carpeta final ya existe (otro nodo terminó el mismo trabajo antes), se
descarta la temporal: queda un solo resultado por job_id.
"""
import json
import os
import shutil
import time
import uuid

METRICS_FILE = "metrics.json"


def write_json_atomic(path: str, obj) -> None:
    tmp = f"{path}.tmp-{uuid.uuid4().hex[:8]}"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def read_json(path: str):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def result_exists(final_dir: str) -> bool:
    return os.path.isfile(os.path.join(final_dir, METRICS_FILE))


def new_temp_dir(results_dir: str, job_id: str, node_id: str) -> str:
    # Dentro de results_dir para que el rename sea en el mismo sistema de archivos.
    base = os.path.join(results_dir, ".tmp")
    os.makedirs(base, exist_ok=True)
    path = os.path.join(base, f"{job_id}__{node_id}__{uuid.uuid4().hex[:8]}")
    os.makedirs(path)
    return path


def cleanup_temp_dirs(results_dir: str, node_id: str, max_age_s: float, now: float = None) -> list:
    """Borra carpetas temporales huérfanas de /results/.tmp (de nodos que se cayeron a
    media ejecución). Se llama al arrancar el nodo, cuando todavía no corre ningún trabajo.

    Se borran:
      * las de ESTE nodo (si el contenedor se reinició, ya no hay quien las use);
      * las de cualquier nodo con más de max_age_s sin cambios: ese trabajo ya
        superó su plazo, así que ningún nodo vivo puede seguir escribiendo ahí.
    Las recientes de otros nodos se dejan: pueden estar entrenando todavía.
    Devuelve la lista de carpetas borradas.
    """
    base = os.path.join(results_dir, ".tmp")
    if not os.path.isdir(base):
        return []
    now = time.time() if now is None else now
    removed = []
    for name in os.listdir(base):
        path = os.path.join(base, name)
        if not os.path.isdir(path):
            continue
        # Nombre: <job_id>__<node_id>__<uuid>  ("__" no aparece en job_id ni en hostnames)
        parts = name.split("__")
        mine = len(parts) == 3 and parts[1] == node_id
        try:
            old = now - os.path.getmtime(path) > max_age_s
        except OSError:
            continue
        if mine or old:
            shutil.rmtree(path, ignore_errors=True)
            removed.append(name)
    return removed


def publish_dir(tmp_dir: str, final_dir: str) -> bool:
    """Mueve tmp_dir a final_dir. Devuelve True si este nodo publicó el resultado,
    False si ya existía uno (el temporal se borra)."""
    os.makedirs(os.path.dirname(final_dir), exist_ok=True)
    try:
        os.rename(tmp_dir, final_dir)
        return True
    except OSError:
        if result_exists(final_dir):
            shutil.rmtree(tmp_dir, ignore_errors=True)
            return False
        raise
