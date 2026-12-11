"""Utilidades compartidas por los scripts que hablan con el coordinador por gRPC."""
import json
import os
import random
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if RAIZ not in sys.path:
    sys.path.insert(0, RAIZ)

PASAJEROS = {"UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED", "ABORTED"}


def conectar(direccion):
    import grpc
    import pipeline_pb2_grpc as pb_grpc
    return pb_grpc.CoordinatorStub(grpc.insecure_channel(direccion))


def con_retry(fn, que="llamada", intentos=12, base=0.5, tope=8.0):
    """Retry con backoff exponencial + jitter (igual que worker/retry.py). Sirve, por ejemplo,
    para esperar a que el coordinador termine de arrancar o vuelva de un reinicio."""
    import grpc
    for i in range(intentos):
        try:
            return fn()
        except grpc.RpcError as exc:
            if exc.code().name not in PASAJEROS or i == intentos - 1:
                raise
            espera = random.uniform(0, min(tope, base * 2 ** i))
            print(f"  {que}: {exc.code().name}; reintento en {espera:.1f}s", flush=True)
            time.sleep(espera)


def data_version_local(data_dir, por_defecto):
    """Si existe data/VERSION.json (lo escribe preparar_datos.py), usar su data_version."""
    ruta = os.path.join(data_dir, "VERSION.json")
    try:
        with open(ruta, encoding="utf-8") as f:
            return json.load(f).get("data_version") or por_defecto
    except (OSError, ValueError):
        return por_defecto


def agregar_csv(ruta, columnas, filas):
    """Añade filas a un CSV (crea el archivo con encabezado si no existe)."""
    import csv
    os.makedirs(os.path.dirname(os.path.abspath(ruta)), exist_ok=True)
    nuevo = not os.path.exists(ruta)
    with open(ruta, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=columnas, extrasaction="ignore")
        if nuevo:
            w.writeheader()
        for fila in filas:
            w.writerow(fila)
