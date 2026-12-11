"""Línea base SIN distribuir (T_base): corre todos los trabajos de un lote en secuencia,
en un solo proceso, sin coordinador ni gRPC. Usa exactamente los mismos pipelines,
configuraciones, semillas y datos que el sistema distribuido.

  python scripts/correr_baseline.py --repeticiones 3
  python scripts/correr_baseline.py --solo cnn --uno      (calibrar: ¿una CNN dura >= 60 s?)

Escribe:
  reportes/baseline_tiempos.csv   una fila por repetición (T_base)
  reportes/baseline_metricas.csv  métricas de referencia de cada trabajo (repetición 1)
"""
import argparse
import csv
import importlib
import json
import os
import shutil
import statistics
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cliente_comun import RAIZ, agregar_csv, data_version_local  # noqa: E402
from common.lotes import cargar_lote, expandir_lote  # noqa: E402
from pipelines.utils import set_seeds  # noqa: E402

COLUMNAS_METRICAS = ["id_ref", "job_id", "modelo", "config", "seed", "segundos", "metricas"]


def correr_trabajo(t, data_dir):
    """Igual que lo hace el nodo: semillas, carpeta de salida y checkpoints nuevos."""
    out = tempfile.mkdtemp(prefix="base_out_")
    ckpt = tempfile.mkdtemp(prefix="base_ckpt_")
    try:
        set_seeds(t["seed"])
        modulo = importlib.import_module(f"pipelines.{t['model_type']}")
        ultimo = {}

        def progreso(epoca, total, loss):
            ultimo.update(epoca=epoca, total=total, loss=loss)

        inicio = time.perf_counter()
        metricas = modulo.run(config=t["config"], data_dir=data_dir, out_dir=out, seed=t["seed"],
                              checkpoint_dir=ckpt, report_progress=progreso)
        return metricas, time.perf_counter() - inicio
    finally:
        shutil.rmtree(out, ignore_errors=True)
        shutil.rmtree(ckpt, ignore_errors=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lote", default=os.path.join(RAIZ, "experimentos", "referencia.json"))
    ap.add_argument("--data", default=os.environ.get("DATA_DIR", "/data"))
    ap.add_argument("--data-version", default=None)
    ap.add_argument("--repeticiones", type=int, default=1)
    ap.add_argument("--solo", choices=["lineal", "mlp", "cnn"], help="correr solo un tipo de modelo")
    ap.add_argument("--uno", action="store_true", help="correr solo el primer trabajo (calibración)")
    ap.add_argument("--salida", default=os.path.join(RAIZ, "reportes"))
    args = ap.parse_args(argv)

    lote = cargar_lote(args.lote)
    dv = args.data_version or data_version_local(args.data, lote.get("data_version", "v1.0-mini"))
    trabajos = expandir_lote(lote, dv)
    if args.solo:
        trabajos = [t for t in trabajos if t["model_type"] == args.solo]
    if args.uno:
        trabajos = trabajos[:1]
    parcial = bool(args.solo or args.uno)
    print(f"línea base: {len(trabajos)} trabajos en secuencia, {args.repeticiones} repetición(es), "
          f"data_version={dv}, TORCH_THREADS={os.environ.get('TORCH_THREADS', '-')}")

    tiempos, duraciones = [], {}
    for rep in range(1, args.repeticiones + 1):
        t0 = time.perf_counter()
        filas = []
        for t in trabajos:
            metricas, seg = correr_trabajo(t, args.data)
            duraciones.setdefault(t["model_type"], []).append(seg)
            print(f"  rep {rep} {t['id_ref']} {t['job_id']} {seg:7.1f}s {json.dumps(metricas)[:110]}", flush=True)
            filas.append({"id_ref": t["id_ref"], "job_id": t["job_id"], "modelo": t["model_type"],
                          "config": json.dumps(t["config"]), "seed": t["seed"], "segundos": round(seg, 3),
                          "metricas": json.dumps(metricas)})
        total = time.perf_counter() - t0
        tiempos.append(total)
        print(f"repetición {rep}: T_base = {total:.1f} s")
        if parcial:
            continue                    # las corridas de calibración no cuentan como T_base
        agregar_csv(os.path.join(args.salida, "baseline_tiempos.csv"),
                    ["fecha", "lote", "repeticion", "trabajos", "segundos"],
                    [{"fecha": time.strftime("%Y-%m-%d %H:%M:%S"), "lote": lote.get("nombre"), "repeticion": rep,
                      "trabajos": len(trabajos), "segundos": round(total, 2)}])
        if rep == 1:
            os.makedirs(args.salida, exist_ok=True)
            with open(os.path.join(args.salida, "baseline_metricas.csv"), "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=COLUMNAS_METRICAS)
                w.writeheader()
                w.writerows(filas)

    print("\nResumen")
    if len(tiempos) > 1:
        print(f"  T_base promedio = {statistics.mean(tiempos):.1f} s, desviación = {statistics.stdev(tiempos):.1f} s")
    print("  Duración por trabajo (para calibrar los plazos = 3 x máximo):")
    for m, ds in duraciones.items():
        print(f"    {m:6}: min {min(ds):6.1f}s  prom {statistics.mean(ds):6.1f}s  máx {max(ds):6.1f}s  "
              f"-> plazo sugerido {int(3 * max(ds)) + 1}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
