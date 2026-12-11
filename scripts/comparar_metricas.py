"""Compara las métricas de la línea base (local) contra las del sistema distribuido.

  python scripts/comparar_metricas.py

Lee reportes/baseline_metricas.csv y /results/<job_id>/metrics.json (o, con
--fuente bd, los resultados guardados en la base de datos central, útil cuando los
nodos estuvieron en varias computadoras), aplica las tolerancias y escribe reportes/comparacion_metricas.csv. Sale con código 1 si algún
trabajo queda fuera de tolerancia o no tiene resultado.
"""
import argparse
import csv
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cliente_comun import RAIZ  # noqa: E402

# (métrica, tipo de tolerancia, valor)
TOLERANCIAS = {
    "lineal": [("rmse", "abs", 1e-6), ("r2", "abs", 1e-6)],
    "mlp": [("rmse", "rel", 0.01), ("r2", "abs", 0.01)],
    "cnn": [("accuracy", "abs", 0.01), ("confusion_matrix", "celdas", 0.01)],
}


def comparar(modelo, local, dist):
    """Devuelve una fila por métrica: (metrica, local, distribuido, delta, tolerancia, ok)."""
    filas = []
    for nombre, tipo, tol in TOLERANCIAS[modelo]:
        a, b = local.get(nombre), dist.get(nombre)
        if a is None or b is None:
            ok = a is None and b is None
            filas.append((nombre, a, b, None, f"{tipo} {tol}", ok))
            continue
        if tipo == "celdas":
            n = sum(map(sum, a)) or 1
            delta = sum(abs(x - y) for fa, fb in zip(a, b) for x, y in zip(fa, fb))
            ok = delta <= tol * n
            filas.append((nombre, json.dumps(a), json.dumps(b), delta, f"<= {tol:.0%} de {n}", ok))
            continue
        delta = abs(float(a) - float(b))
        limite = tol * abs(float(a)) if tipo == "rel" else tol
        filas.append((nombre, a, b, delta, f"{tipo} {tol}", delta <= limite))
    return filas


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--baseline", default=os.path.join(RAIZ, "reportes", "baseline_metricas.csv"))
    ap.add_argument("--resultados", default=os.environ.get("RESULTS_DIR", "/results"))
    ap.add_argument("--salida", default=os.path.join(RAIZ, "reportes", "comparacion_metricas.csv"))
    ap.add_argument("--fuente", choices=["carpeta", "bd"], default="carpeta",
                    help="de dónde leer los resultados del sistema distribuido")
    args = ap.parse_args(argv)

    with open(args.baseline, encoding="utf-8") as f:
        base = list(csv.DictReader(f))
    desde_bd = {}
    if args.fuente == "bd":
        from common import servicio_datos as sd
        desde_bd = {f.job_id: json.loads(f.metrics_json or "{}") for f in sd.listar_resultados()}
    salida, resumen, mal = [], {}, 0
    for fila in base:
        modelo, jid = fila["modelo"], fila["job_id"]
        r = resumen.setdefault(modelo, {"trabajos": 0, "ok": 0, "fuera": 0, "faltan": 0, "delta_max": 0.0})
        r["trabajos"] += 1
        ruta = os.path.join(args.resultados, jid, "metrics.json")
        if (args.fuente == "bd" and jid not in desde_bd) or (args.fuente == "carpeta" and not os.path.isfile(ruta)):
            r["faltan"] += 1
            mal += 1
            salida.append({"id_ref": fila["id_ref"], "job_id": jid, "modelo": modelo, "metrica": "-",
                           "ok": "FALTA RESULTADO"})
            continue
        if args.fuente == "bd":
            dist = desde_bd[jid]
        else:
            with open(ruta, encoding="utf-8") as f:
                dist = json.load(f)
        filas = comparar(modelo, json.loads(fila["metricas"]), dist)
        todo_ok = all(ok for *_, ok in filas)
        r["ok" if todo_ok else "fuera"] += 1
        mal += 0 if todo_ok else 1
        for nombre, a, b, delta, tol, ok in filas:
            if isinstance(delta, (int, float)) and nombre != "confusion_matrix":
                r["delta_max"] = max(r["delta_max"], delta)
            salida.append({"id_ref": fila["id_ref"], "job_id": jid, "modelo": modelo, "metrica": nombre,
                           "local": a, "distribuido": b, "delta": delta, "tolerancia": tol, "ok": ok})

    os.makedirs(os.path.dirname(os.path.abspath(args.salida)), exist_ok=True)
    with open(args.salida, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["id_ref", "job_id", "modelo", "metrica", "local", "distribuido", "delta",
                                          "tolerancia", "ok"])
        w.writeheader()
        w.writerows(salida)

    print(f"{'modelo':8} {'trabajos':>8} {'dentro':>7} {'fuera':>6} {'faltan':>7} {'Δ máx':>12}")
    for m, r in resumen.items():
        print(f"{m:8} {r['trabajos']:8} {r['ok']:7} {r['fuera']:6} {r['faltan']:7} {r['delta_max']:12.3g}")
    print(f"detalle en {args.salida}")
    return 1 if mal else 0


if __name__ == "__main__":
    sys.exit(main())
