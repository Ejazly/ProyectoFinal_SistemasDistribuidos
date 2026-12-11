"""Pipeline FALSO para probar el nodo sin los modelos reales.

Simula épocas con time.sleep, guarda checkpoint en cada época (si se reasigna,
continúa donde se quedó) y devuelve métricas deterministas: el mismo trabajo
siempre da las mismas métricas, aunque se reanude desde un checkpoint.

Config que entiende:  {"epochs": 5, "seconds_per_epoch": 1.0}
"""
import hashlib
import json
import os
import time

from pipelines.utils import load_checkpoint, save_checkpoint


def _h(seed, config):
    raw = f"{seed}|{json.dumps(config, sort_keys=True)}".encode()
    return int(hashlib.sha256(raw).hexdigest()[:8], 16) / 0xFFFFFFFF  # 0..1


def run(config, data_dir, out_dir, seed, checkpoint_dir, report_progress):
    epochs = int(config.get("epochs", 5))
    sec = float(config.get("seconds_per_epoch", 1.0))
    h = _h(seed, config)

    state = load_checkpoint(checkpoint_dir) or {"epoch": 0}
    if state["epoch"]:
        print(f"reanudando desde la época {state['epoch']}", flush=True)

    loss = None
    for epoch in range(state["epoch"], epochs):
        time.sleep(sec)
        loss = (0.9 + 0.2 * h) / (1 + epoch)
        save_checkpoint(checkpoint_dir, {"epoch": epoch + 1})
        report_progress(epoch + 1, epochs, loss)

    final_loss = (0.9 + 0.2 * h) / epochs if epochs else 1.0
    with open(os.path.join(out_dir, "model.json"), "w", encoding="utf-8") as f:
        json.dump({"tipo": "falso", "config": config, "seed": seed}, f)
    return {"rmse": round(final_loss * 10, 6), "r2": round(1 - final_loss, 6), "epochs": epochs}
