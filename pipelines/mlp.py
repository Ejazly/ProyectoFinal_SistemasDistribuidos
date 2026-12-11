"""Pipeline MLP (perceptrón multicapa) en PyTorch, solo CPU.

La misma tarea que la regresión lineal (objetos.csv -> puntos de lidar), para
compararla: la MLP puede capturar relaciones no lineales (los puntos caen con el
cuadrado de la distancia). Métricas: RMSE y R².

Config:
  capas       lista de neuronas por capa oculta (por defecto [64, 32])
  lr          tasa de aprendizaje de Adam (por defecto 0.001)
  epochs      épocas (por defecto 20)
  batch_size  (por defecto 64)
  normalizar  estandarizar las entradas (por defecto true)
  objetivo    "puntos_lidar" | "log_puntos_lidar" | "velocidad"

Checkpoint en CADA época (modelo, optimizador, época, estado del RNG): si el nodo
se cae, el nodo que recibe el trabajo continúa desde la última época guardada.
El barajado de cada época usa un generador con semilla seed*1000 + época, así que
reanudar da exactamente lo mismo que no interrumpir.
"""
import os

import numpy as np
import torch
from torch import nn
from torch.utils.data import DataLoader, TensorDataset

from pipelines.datos import cargar_tabular, finito, r2, rmse, validar_config
from common import servicio_datos as sd
from pipelines.utils import load_checkpoint, save_checkpoint

POR_DEFECTO = {"capas": [64, 32], "lr": 0.001, "epochs": 20, "batch_size": 64,
               "normalizar": True, "objetivo": "puntos_lidar"}


def construir_red(n_entradas, capas):
    if not isinstance(capas, list) or not capas or not all(isinstance(c, int) and c > 0 for c in capas):
        raise ValueError(f"capas debe ser una lista de enteros positivos, no {capas!r}")
    modulos, previo = [], n_entradas
    for c in capas:
        modulos += [nn.Linear(previo, c), nn.ReLU()]
        previo = c
    modulos.append(nn.Linear(previo, 1))
    return nn.Sequential(*modulos)


def run(config, data_dir, out_dir, seed, checkpoint_dir, report_progress):
    cfg = validar_config(config, POR_DEFECTO, "mlp")
    epochs, lr, bs = int(cfg["epochs"]), float(cfg["lr"]), int(cfg["batch_size"])
    if epochs < 1 or lr <= 0 or bs < 1:
        raise ValueError("epochs, lr y batch_size deben ser positivos")

    datos, columnas = cargar_tabular(data_dir, cfg["objetivo"])
    X_tr, y_tr, _ = datos["train"]
    # Escalas calculadas SOLO con entrenamiento.
    if cfg["normalizar"]:
        mx, sx = X_tr.mean(axis=0), X_tr.std(axis=0) + 1e-8
    else:
        mx, sx = np.zeros(X_tr.shape[1]), np.ones(X_tr.shape[1])
    # La salida siempre se estandariza internamente (los puntos de lidar llegan a miles y
    # harían la pérdida enorme); las métricas se calculan en la escala original.
    my, sy = float(y_tr.mean()), float(y_tr.std() + 1e-8)

    def tensor_x(X):
        return torch.tensor((X - mx) / sx, dtype=torch.float32)

    ds = TensorDataset(tensor_x(X_tr), torch.tensor((y_tr - my) / sy, dtype=torch.float32))
    red = construir_red(len(columnas), cfg["capas"])
    opt = torch.optim.Adam(red.parameters(), lr=lr)
    perdida = nn.MSELoss()

    inicio = 0
    sd.traer_checkpoint(checkpoint_dir)       # por si otra computadora avanzó más
    ckpt = load_checkpoint(checkpoint_dir)
    if ckpt is not None:
        try:
            red.load_state_dict(ckpt["model"])
            opt.load_state_dict(ckpt["optim"])
            torch.set_rng_state(ckpt["rng"])
            inicio = int(ckpt["epoch"])
            print(f"reanudando desde la época {inicio}", flush=True)
        except (KeyError, RuntimeError, ValueError) as exc:
            print(f"checkpoint incompatible ({exc}); se empieza desde 0", flush=True)
            inicio = 0

    for epoca in range(inicio, epochs):
        g = torch.Generator().manual_seed(int(seed) * 1000 + epoca)
        loader = DataLoader(ds, batch_size=bs, shuffle=True, generator=g, num_workers=0)
        red.train()
        total = 0.0
        for xb, yb in loader:
            opt.zero_grad()
            loss = perdida(red(xb).squeeze(1), yb)
            loss.backward()
            opt.step()
            total += loss.item() * len(xb)
        loss_epoca = total / len(ds)
        save_checkpoint(checkpoint_dir, {"epoch": epoca + 1, "model": red.state_dict(),
                                         "optim": opt.state_dict(), "rng": torch.get_rng_state()})
        sd.subir_checkpoint(checkpoint_dir, epoca + 1)   # copia en la base de datos central
        report_progress(epoca + 1, epochs, loss_epoca)

    red.eval()
    metricas = {}
    with torch.no_grad():
        for split, sufijo in (("val", "_val"), ("test", "")):
            X, y, y_orig = datos[split]
            p = red(tensor_x(X)).squeeze(1).numpy().astype(np.float64) * sy + my
            metricas["rmse" + sufijo] = finito(rmse(y, p))
            metricas["r2" + sufijo] = finito(r2(y, p))
            if cfg["objetivo"] == "log_puntos_lidar":
                metricas["rmse_original" + sufijo] = finito(rmse(y_orig, np.expm1(p)))
    metricas["epochs"] = epochs

    torch.save({"estado": red.state_dict(), "config": cfg, "columnas": columnas,
                "escalas": {"mx": mx.tolist(), "sx": sx.tolist(), "my": my, "sy": sy}},
               os.path.join(out_dir, "model.pt"))
    sd.guardar_resultado(checkpoint_dir, metricas, out_dir)   # resultado en la base central
    return metricas
