"""Muestra el contenido de la base de datos central (el servicio de datos).

  docker compose run --rm herramientas python scripts/ver_bd.py
  docker compose run --rm herramientas python scripts/ver_bd.py --resultados

Imprime qué versión de los datos tiene, cuántas filas hay en cada tabla, qué nodos
de qué computadoras se registraron y, con --resultados, los resultados guardados.
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import servicio_datos as sd  # noqa: E402

DESCRIPCION = {
    "objetos": "una fila por objeto anotado de nuScenes (objetos.csv)",
    "recortes": "una imagen de 64x64 por objeto, con su grupo (recortes.npy)",
    "archivos": "los archivos completos que descargan los nodos",
    "checkpoints": "el último checkpoint de cada trabajo",
    "resultados": "métricas y modelo de cada trabajo terminado (uno por job_id)",
    "nodos": "qué nodo corre en qué computadora",
}


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--resultados", action="store_true", help="listar los resultados guardados")
    args = ap.parse_args(argv)
    if not sd.activo():
        print("falta DATA_SERVICE_ADDR (dirección del servicio de datos, p. ej. datos:50052)")
        return 1
    r = sd.resumen()
    print(f"Base de datos central en {sd.direccion()}  ({r.ruta}, {r.bytes_total / 1e6:.0f} MB)")
    print(f"Versión de los datos: {r.data_version or '(sin datos cargados)'}\n")
    print(f"{'tabla':12} {'filas':>8}  contenido")
    for t in r.tablas:
        print(f"{t.tabla:12} {t.filas:8}  {DESCRIPCION.get(t.tabla, '')}")
    print(f"\nObjetos por split: {dict(r.objetos_por_split)}")
    print(f"Recortes por grupo: {dict(r.recortes_por_grupo)}")
    print("\nNodos registrados por computadora:")
    for n in r.nodos:
        print(f"  {n.equipo:22} {n.nodo:14} {n.plataforma}")
    if args.resultados:
        print(f"\n{'job_id':26} {'nodo':14} {'modelo':>9}  guardado   métricas")
        for f in sd.listar_resultados():
            met = json.loads(f.metrics_json or "{}")
            corto = {k: (round(v, 4) if isinstance(v, float) else v) for k, v in met.items()
                     if k in ("rmse", "r2", "accuracy", "rmse_val", "accuracy_val")}
            hora = time.strftime("%H:%M:%S", time.localtime(f.guardado_en))
            print(f"{f.job_id:26} {f.nodo:14} {f.bytes_modelo:8}B  {hora}  {corto}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
