"""Automatiza la medición de T_distribuido con 1, 2 y 4 nodos (se corre en el ANFITRIÓN).

Solo usa la biblioteca estándar de Python (más el comando `docker`).

  python scripts/medir.py --nodos 1 2 4 --repeticiones 3
  python scripts/medir.py --nodos 4 --repeticiones 3 --etiqueta E5-fifo --env DESPACHO=fifo

Para cada número de nodos y cada repetición:
  1. docker compose down -v        (borra también el estado del coordinador)
  2. docker compose run --rm limpiar   (borra results/ y checkpoints/: si no, la
     idempotencia reutilizaría los resultados y el tiempo saldría casi 0)
  3. t0 -> docker compose up -d --scale worker=N   (cuenta el arranque de contenedores)
  4. encola el lote y espera a que todos terminen -> t1
Escribe reportes/tiempos.csv y, si existe reportes/baseline_tiempos.csv, calcula la
reducción (%) = (T_base - T_distribuido) / T_base x 100.
"""
import argparse
import csv
import os
import statistics
import subprocess
import sys
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def sh(cmd, env, check=True):
    print("$", " ".join(cmd), flush=True)
    return subprocess.run(cmd, cwd=RAIZ, env=env, check=check)


def leer_csv(ruta):
    if not os.path.exists(ruta):
        return []
    with open(ruta, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--nodos", type=int, nargs="+", default=[1, 2, 4])
    ap.add_argument("--repeticiones", type=int, default=3)
    ap.add_argument("--lote", default="experimentos/referencia.json")
    ap.add_argument("--etiqueta", default="referencia")
    ap.add_argument("--env", action="append", default=[], help="VAR=valor para docker compose (p. ej. DESPACHO=fifo)")
    ap.add_argument("--grafica", action="store_true", help="guardar reportes/tiempos.png (necesita matplotlib)")
    args = ap.parse_args(argv)

    env = dict(os.environ)
    for par in args.env:
        k, _, v = par.partition("=")
        env[k] = v
    salida = os.path.join(RAIZ, "reportes", "tiempos.csv")
    os.makedirs(os.path.dirname(salida), exist_ok=True)

    for n in args.nodos:
        for rep in range(1, args.repeticiones + 1):
            print(f"\n===== {args.etiqueta}: {n} nodo(s), repetición {rep}/{args.repeticiones} =====")
            sh(["docker", "compose", "down", "-v"], env)
            sh(["docker", "compose", "run", "--rm", "limpiar"], env)
            t0 = time.time()
            sh(["docker", "compose", "up", "-d", "--no-build", "--scale", f"worker={n}"], env)
            r = sh(["docker", "compose", "run", "--rm", "herramientas", "python", "scripts/enviar_referencia.py",
                    "--lote", args.lote, "--esperar", "--sin-csv", "--intervalo", "2"], env, check=False)
            seg = time.time() - t0
            print(f"T_distribuido ({n} nodos, rep {rep}) = {seg:.1f} s  (código {r.returncode})")
            nuevo = not os.path.exists(salida)
            with open(salida, "a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if nuevo:
                    w.writerow(["fecha", "etiqueta", "nodos", "repeticion", "segundos", "todos_terminados", "env"])
                w.writerow([time.strftime("%Y-%m-%d %H:%M:%S"), args.etiqueta, n, rep, round(seg, 2),
                            r.returncode == 0, " ".join(args.env)])
    sh(["docker", "compose", "down"], env)

    # ---------- resumen ----------
    base = [float(f["segundos"]) for f in leer_csv(os.path.join(RAIZ, "reportes", "baseline_tiempos.csv"))]
    t_base = statistics.mean(base) if base else None
    filas = [f for f in leer_csv(salida) if f["etiqueta"] == args.etiqueta]
    print(f"\n{'nodos':>5} {'n':>3} {'promedio':>9} {'desv':>7} {'CV%':>5} {'reducción%':>11} {'aceleración':>11}")
    if t_base:
        print(f"{'base':>5} {len(base):3} {t_base:9.1f} {statistics.stdev(base) if len(base) > 1 else 0:7.1f}")
    puntos = []
    for n in sorted({int(f["nodos"]) for f in filas}):
        ts = [float(f["segundos"]) for f in filas if int(f["nodos"]) == n]
        m = statistics.mean(ts)
        s = statistics.stdev(ts) if len(ts) > 1 else 0.0
        red = (t_base - m) / t_base * 100 if t_base else float("nan")
        acel = t_base / m if t_base else float("nan")
        puntos.append((n, m, s, red))
        print(f"{n:5} {len(ts):3} {m:9.1f} {s:7.1f} {s / m * 100:5.1f} {red:11.1f} {acel:11.2f}")

    if args.grafica and puntos:
        try:
            import matplotlib
            matplotlib.use("Agg")
            import matplotlib.pyplot as plt
        except ImportError:
            print("matplotlib no está instalado en el anfitrión: se omite la gráfica")
            return 0
        etiquetas = (["base"] if t_base else []) + [f"{n} nodo(s)" for n, *_ in puntos]
        valores = ([t_base] if t_base else []) + [m for _, m, _, _ in puntos]
        errores = ([statistics.stdev(base) if len(base) > 1 else 0] if t_base else []) + [s for *_, s, _ in puntos]
        fig, ax = plt.subplots(figsize=(7, 4))
        barras = ax.bar(etiquetas, valores, yerr=errores, capsize=4, color="#4C78A8")
        for b, (_, _, _, red) in zip(barras[1 if t_base else 0:], puntos):
            if t_base:
                ax.annotate(f"{red:.0f}%", (b.get_x() + b.get_width() / 2, b.get_height()), ha="center",
                            va="bottom", xytext=(0, 4), textcoords="offset points")
        ax.set_ylabel("segundos")
        ax.set_title(f"Tiempo del conjunto '{args.etiqueta}' (promedio ± desv. est.)")
        fig.tight_layout()
        fig.savefig(os.path.join(RAIZ, "reportes", "tiempos.png"), dpi=150)
        print("gráfica en reportes/tiempos.png")
    return 0


if __name__ == "__main__":
    sys.exit(main())
