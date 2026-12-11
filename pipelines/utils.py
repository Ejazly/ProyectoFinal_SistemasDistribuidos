"""Utilidades compartidas por las plantillas de pipeline: semillas y checkpoints."""
import os
import pickle
import random
import uuid

CHECKPOINT_FILE = "checkpoint.pt"


def set_seeds(seed: int) -> None:
    """Fija todas las semillas para que repetir un trabajo dé las mismas métricas."""
    seed = int(seed)
    os.environ["PYTHONHASHSEED"] = str(seed)
    random.seed(seed)
    try:
        import numpy as np
        np.random.seed(seed)
    except ImportError:
        pass
    try:
        import torch
        torch.manual_seed(seed)
        torch.use_deterministic_algorithms(True, warn_only=True)
        threads = int(os.environ.get("TORCH_THREADS", "0"))
        if threads > 0:
            torch.set_num_threads(threads)
    except ImportError:
        pass


def save_checkpoint(checkpoint_dir: str, state: dict) -> None:
    """Guarda el estado (p. ej. {"epoch": 3, "model": model.state_dict(),
    "optim": opt.state_dict()}) de forma atómica."""
    os.makedirs(checkpoint_dir, exist_ok=True)
    final = os.path.join(checkpoint_dir, CHECKPOINT_FILE)
    tmp = f"{final}.tmp-{uuid.uuid4().hex[:8]}"
    try:
        import torch
        torch.save(state, tmp)
    except ImportError:
        with open(tmp, "wb") as f:
            pickle.dump(state, f)
    os.replace(tmp, final)


def load_checkpoint(checkpoint_dir: str):
    """Devuelve el último estado guardado, o None si no hay checkpoint."""
    path = os.path.join(checkpoint_dir, CHECKPOINT_FILE)
    if not os.path.isfile(path):
        return None
    try:
        import torch
        return torch.load(path, weights_only=False)
    except ImportError:
        with open(path, "rb") as f:
            return pickle.load(f)
