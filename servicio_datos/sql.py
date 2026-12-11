"""Consultas SQL de solo lectura sobre las dos bases del sistema.

Corre dentro del contenedor `datos`, que tiene montadas las dos bases:

  docker compose exec datos python servicio_datos/sql.py --tablas
  docker compose exec datos python servicio_datos/sql.py "SELECT grupo, COUNT(*) FROM objetos GROUP BY grupo"
  docker compose exec datos python servicio_datos/sql.py --bd coordinador "SELECT state, COUNT(*) FROM trabajos GROUP BY state"
  docker compose exec datos python servicio_datos/sql.py --copia /tmp/datos.db     (y luego docker compose cp datos:/tmp/datos.db .)

--bd central      (por defecto) /bd/datos.db: datos de nuScenes, checkpoints y resultados
--bd coordinador  /state/coordinador.db: cola de trabajos, nodos, envíos y eventos

La base se abre en modo solo lectura: con este script no se puede modificar nada.
"""
import argparse
import os
import sqlite3
import sys

BASES = {
    "central": os.environ.get("BD_PATH", "/bd/datos.db"),
    "coordinador": os.environ.get("COORD_DB_PATH", "/state/coordinador.db"),
}
ANCHO_MAX = 60


def abrir(nombre):
    ruta = BASES[nombre]
    if not os.path.exists(ruta):
        sys.exit(f"no existe {ruta}: ¿está levantado el sistema en esta computadora?")
    return sqlite3.connect(f"file:{ruta}?mode=ro", uri=True), ruta


def texto(valor):
    if isinstance(valor, bytes):
        return f"<{len(valor)} bytes>"
    s = "" if valor is None else str(valor)
    return s if len(s) <= ANCHO_MAX else s[: ANCHO_MAX - 1] + "…"


def imprimir(columnas, filas):
    filas = [[texto(v) for v in f] for f in filas]
    anchos = [max([len(c)] + [len(f[i]) for f in filas]) for i, c in enumerate(columnas)]
    print("  ".join(c.ljust(a) for c, a in zip(columnas, anchos)))
    print("  ".join("-" * a for a in anchos))
    for f in filas:
        print("  ".join(v.ljust(a) for v, a in zip(f, anchos)))
    print(f"({len(filas)} filas)")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("consulta", nargs="?", help="consulta SQL (SELECT ...)")
    ap.add_argument("--bd", choices=sorted(BASES), default="central")
    ap.add_argument("--tablas", action="store_true", help="lista las tablas con su número de filas y columnas")
    ap.add_argument("--copia", metavar="RUTA", help="guarda una copia completa y consistente de la base en RUTA")
    ap.add_argument("--limite", type=int, default=50, help="máximo de filas a mostrar (50)")
    args = ap.parse_args(argv)
    con, ruta = abrir(args.bd)
    print(f"base: {ruta}\n")
    if args.copia:
        destino = sqlite3.connect(args.copia)
        con.backup(destino)              # copia consistente aunque la base se esté escribiendo
        destino.close()
        print(f"copia guardada en {args.copia} ({os.path.getsize(args.copia) / 1e6:.1f} MB)")
        return 0
    if args.tablas or not args.consulta:
        filas = []
        for (t,) in con.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
            n = con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0]
            cols = ", ".join(r[1] for r in con.execute(f'PRAGMA table_info("{t}")'))
            filas.append((t, n, cols))
        imprimir(["tabla", "filas", "columnas"], filas)
        return 0
    try:
        cur = con.execute(args.consulta)
    except sqlite3.Error as exc:
        print(f"error en la consulta: {exc}")
        return 1
    columnas = [d[0] for d in cur.description or []]
    imprimir(columnas, cur.fetchmany(args.limite))
    return 0


if __name__ == "__main__":
    sys.exit(main())
