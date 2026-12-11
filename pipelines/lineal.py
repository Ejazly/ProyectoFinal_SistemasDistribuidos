"""Pipeline de regresión lineal (scikit-learn). Es la línea base.

Tarea: predecir el número de puntos de lidar de un objeto a partir de su distancia,
tamaño, visibilidad y grupo. Datos: objetos.csv. Métricas: RMSE y R².

Config:
  regularizacion  "ninguna" (LinearRegression) | "ridge" | "lasso"   (por defecto "ridge")
  alpha           fuerza de la regularización (por defecto 1)
  normalizar      StandardScaler antes del modelo (por defecto true)
  objetivo        "puntos_lidar" | "log_puntos_lidar" | "velocidad"
"""
import os

import joblib
import numpy as np
from sklearn.linear_model import Lasso, LinearRegression, Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from common import servicio_datos as sd
from pipelines.datos import cargar_tabular, finito, r2, rmse, validar_config

POR_DEFECTO = {"regularizacion": "ridge", "alpha": 1.0, "normalizar": True, "objetivo": "puntos_lidar"}


def _modelo(cfg, seed):
    reg = cfg["regularizacion"]
    alpha = float(cfg["alpha"])
    if reg == "ninguna":
        est = LinearRegression()
    elif reg == "ridge":
        if alpha <= 0:
            raise ValueError("alpha debe ser > 0")
        est = Ridge(alpha=alpha)
    elif reg == "lasso":
        if alpha <= 0:
            raise ValueError("alpha debe ser > 0")
        est = Lasso(alpha=alpha, max_iter=20000, random_state=seed)
    else:
        raise ValueError(f"regularizacion debe ser ninguna, ridge o lasso, no '{reg}'")
    pasos = [("escala", StandardScaler())] if cfg["normalizar"] else []
    return Pipeline(pasos + [("modelo", est)])


def run(config, data_dir, out_dir, seed, checkpoint_dir, report_progress):
    cfg = validar_config(config, POR_DEFECTO, "lineal")
    datos, columnas = cargar_tabular(data_dir, cfg["objetivo"])
    X_tr, y_tr, _ = datos["train"]
    modelo = _modelo(cfg, seed)
    modelo.fit(X_tr, y_tr)                  # entrena en segundos: no hace falta checkpoint

    mse_train = float(np.mean((modelo.predict(X_tr) - y_tr) ** 2))
    report_progress(1, 1, mse_train)

    metricas = {}
    for split, sufijo in (("val", "_val"), ("test", "")):
        X, y, y_orig = datos[split]
        p = modelo.predict(X)
        metricas["rmse" + sufijo] = finito(rmse(y, p))
        metricas["r2" + sufijo] = finito(r2(y, p))
        if cfg["objetivo"] == "log_puntos_lidar":
            metricas["rmse_original" + sufijo] = finito(rmse(y_orig, np.expm1(p)))
    metricas["n_train"] = int(len(y_tr))
    metricas["n_test"] = int(len(datos["test"][1]))

    joblib.dump({"modelo": modelo, "columnas": columnas, "config": cfg},
                os.path.join(out_dir, "model.joblib"))
    sd.guardar_resultado(checkpoint_dir, metricas, out_dir)   # resultado en la base central
    return metricas
