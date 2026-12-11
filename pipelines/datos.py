"""Carga común de los datos preparados (objetos.csv y recortes.npy) para los 3 pipelines.

Los splits vienen YA asignados por escena desde scripts/preparar_datos.py; aquí
solo se leen. Así lineal, MLP y CNN usan exactamente la misma partición.
"""
import os

import numpy as np

ENTRADAS_NUMERICAS = ["distancia", "ancho", "largo", "alto", "visibilidad"]
GRUPOS = ["vehiculo", "peaton", "otros"]
OBJETIVOS = ("puntos_lidar", "log_puntos_lidar", "velocidad")
SPLITS = ("train", "val", "test")


def validar_config(config: dict, permitidas: dict, modelo: str) -> dict:
    """Completa con valores por defecto y rechaza llaves desconocidas (ValueError: el nodo
    lo marca como error NO reintentable, porque reintentar no lo arreglaría)."""
    desconocidas = set(config) - set(permitidas)
    if desconocidas:
        raise ValueError(f"{modelo}: llaves no reconocidas {sorted(desconocidas)}; "
                         f"permitidas: {sorted(permitidas)}")
    salida = dict(permitidas)
    salida.update(config)
    return salida


def cargar_tabular(data_dir: str, objetivo: str = "puntos_lidar"):
    """Devuelve {split: (X, y, y_original)} y los nombres de las columnas de X.

    X = distancia, ancho, largo, alto, visibilidad + grupo en one-hot.
    Nunca se usa puntos_radar como entrada (es casi el mismo fenómeno que puntos_lidar).
    """
    import pandas as pd

    if objetivo not in OBJETIVOS:
        raise ValueError(f"objetivo debe ser uno de {OBJETIVOS}, no '{objetivo}'")
    df = pd.read_csv(os.path.join(data_dir, "objetos.csv"))
    columnas = ENTRADAS_NUMERICAS + [f"grupo_{g}" for g in GRUPOS]
    for g in GRUPOS:
        df[f"grupo_{g}"] = (df["grupo"] == g).astype(np.float64)
    if objetivo == "velocidad":
        y_orig = df["velocidad"].to_numpy(np.float64)
        y = y_orig
    else:
        y_orig = df["puntos_lidar"].to_numpy(np.float64)
        y = np.log1p(y_orig) if objetivo == "log_puntos_lidar" else y_orig
    X = df[columnas].to_numpy(np.float64)
    splits = {}
    for s in SPLITS:
        m = (df["split"] == s).to_numpy()
        if not m.any():
            raise ValueError(f"objetos.csv no tiene filas de '{s}'")
        splits[s] = (X[m], y[m], y_orig[m])
    return splits, columnas


def cargar_recortes(data_dir: str, img: int):
    """Devuelve {split: (imagenes uint8 N x img x img x 3, etiquetas int64)} y la media/desviación
    por canal del split de entrenamiento (en escala 0-1).

    Se guarda en uint8 para ahorrar memoria (4 veces menos que float32); la
    normalización se hace por lote dentro del entrenamiento.
    """
    arr = np.load(os.path.join(data_dir, "recortes.npy"))
    imgs = arr["img"]
    tam = imgs.shape[1]
    if img != tam:
        if img > tam or tam % img:
            raise ValueError(f"img={img} no es compatible con recortes de {tam}x{tam} (usar un divisor, p. ej. 32)")
        f = tam // img
        # Reducción por promedio de bloques f x f (equivale a interpolación "area"). Se hace por
        # bloques de 1024 imágenes en float32 para no crear un temporal enorme (límite de 3 GB por nodo).
        reducidas = np.empty((len(imgs), img, img, 3), dtype=np.uint8)
        for i in range(0, len(imgs), 1024):
            bloque = imgs[i:i + 1024].astype(np.float32)
            reducidas[i:i + 1024] = bloque.reshape(len(bloque), img, f, img, f, 3).mean(axis=(2, 4)).round()
        imgs = reducidas
    splits = {}
    for i, s in enumerate(SPLITS):
        m = arr["split"] == i
        if not m.any():
            raise ValueError(f"recortes.npy no tiene recortes de '{s}'")
        splits[s] = (np.ascontiguousarray(imgs[m]), arr["grupo"][m].astype(np.int64))
    entren = splits["train"][0]
    media = np.zeros(3)
    var = np.zeros(3)
    for i in range(0, len(entren), 2048):                 # por bloques, para no duplicar memoria
        bloque = entren[i:i + 2048].astype(np.float64) / 255.0
        media += bloque.sum(axis=(0, 1, 2))
    n = len(entren) * entren.shape[1] * entren.shape[2]
    media /= n
    for i in range(0, len(entren), 2048):
        bloque = entren[i:i + 2048].astype(np.float64) / 255.0
        var += ((bloque - media) ** 2).sum(axis=(0, 1, 2))
    desv = np.sqrt(var / n) + 1e-6
    return splits, media.astype(np.float32), desv.astype(np.float32)


def rmse(y, p):
    return float(np.sqrt(np.mean((np.asarray(y) - np.asarray(p)) ** 2)))


def r2(y, p):
    y, p = np.asarray(y, dtype=np.float64), np.asarray(p, dtype=np.float64)
    ss_tot = float(((y - y.mean()) ** 2).sum())
    return float(1 - ((y - p) ** 2).sum() / ss_tot) if ss_tot > 0 else 0.0


def finito(x):
    """NaN/inf -> None (si la red diverge con lr alto, la métrica queda vacía, no inválida)."""
    x = float(x)
    return x if np.isfinite(x) else None
