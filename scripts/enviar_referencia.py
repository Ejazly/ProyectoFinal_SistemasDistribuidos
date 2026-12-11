"""Envía un lote de trabajos al coordinador por gRPC (por defecto, los 34 de referencia).

Ejemplos (dentro del contenedor "herramientas"):
  python scripts/enviar_referencia.py --esperar
  python scripts/enviar_referencia.py --lote experimentos/E1_normalizar.json --esperar
  python scripts/enviar_referencia.py --solo-listar        (job_id calculados localmente, sin enviar)
  python scripts/enviar_referencia.py --estado             (estado de todos los trabajos)

Cada envío del lote es una petición SubmitJob (con su grid). El script comprueba que
los job_id que devuelve el coordinador son los mismos que calcula localmente con
common/lotes.py (idempotencia: mismo trabajo => mismo job_id).
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cliente_comun import RAIZ, agregar_csv, con_retry, conectar, data_version_local  # noqa: E402
from common.lotes import cargar_lote, elegir_mejor, expandir_lote  # noqa: E402

TERMINALES = ("terminado", "fallido")
COLUMNAS_BITACORA = ["fecha", "lote", "id_ref", "job_id", "modelo", "config", "seed", "data_version", "estado",
                     "nodo", "intentos", "reasignado", "segundos", "metricas"]


def resumen(jobs):
    c = {"pendiente": 0, "corriendo": 0, "terminado": 0, "fallido": 0}
    for j in jobs:
        c[j.state] = c.get(j.state, 0) + 1
    c["reasignados"] = sum(1 for j in jobs if j.reassigned > 0)
    return c


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lote", default=os.path.join(RAIZ, "experimentos", "referencia.json"))
    ap.add_argument("--coordinador", default=os.environ.get("COORDINATOR_ADDR", "coordinator:50051"))
    ap.add_argument("--data", default=os.environ.get("DATA_DIR", "/data"))
    ap.add_argument("--data-version", default=None, help="por defecto: data/VERSION.json o la del lote")
    ap.add_argument("--esperar", action="store_true", help="esperar a que todos terminen")
    ap.add_argument("--estado", action="store_true", help="solo mostrar el estado de todos los trabajos")
    ap.add_argument("--solo-listar", action="store_true", help="listar job_id sin enviar")
    ap.add_argument("--salida", default=os.path.join(RAIZ, "reportes"))
    ap.add_argument("--sin-csv", action="store_true", help="no escribir reportes/bitacora_resultados.csv")
    ap.add_argument("--intervalo", type=float, default=3.0)
    args = ap.parse_args(argv)

    lote = cargar_lote(args.lote)
    dv = args.data_version or data_version_local(args.data, lote.get("data_version", "v1.0-mini"))
    trabajos = expandir_lote(lote, dv)

    if args.solo_listar:
        print(f"lote {lote.get('nombre')}: {len(trabajos)} trabajos (data_version={dv})")
        for t in trabajos:
            print(f"{t['id_ref']:7} {t['job_id']:26} {t['model_type']:6} seed={t['seed']} {json.dumps(t['config'])}")
        return 0

    import pipeline_pb2 as pb
    stub = conectar(args.coordinador)

    if args.estado:
        st = con_retry(lambda: stub.GetStatus(pb.StatusRequest(), timeout=10), "GetStatus")
        print(resumen(st.jobs))
        for j in st.jobs:
            print(f"{j.job_id:26} {j.state:10} nodo={j.node_id or '-':14} intentos={j.attempts} "
                  f"reasignado={j.reassigned} {j.metrics_json[:120]}")
        return 0

    print(f"enviando lote '{lote.get('nombre')}' ({len(trabajos)} trabajos, data_version={dv}) a {args.coordinador}")
    t0 = time.time()
    ids_todos = []
    for i, envio in enumerate(lote["envios"]):
        esperados = [t["job_id"] for t in trabajos if t["envio"] == i]
        seed = int(envio.get("seed", lote.get("seed", 42)))
        req = pb.SubmitRequest(model_type=envio["model_type"], config_json=json.dumps(envio.get("config", {})),
                               grid_json=json.dumps(envio.get("grid", {})) if envio.get("grid") else "",
                               seed=seed, data_version=dv)
        ids = list(con_retry(lambda: stub.SubmitJob(req, timeout=10), "SubmitJob").job_ids)
        estado = "OK" if ids == esperados else "ADVERTENCIA: no coinciden con los calculados localmente"
        print(f"  envío {i + 1}: {envio['model_type']} -> {len(ids)} job_id ({estado})")
        ids_todos += ids

    if not args.esperar:
        print("encolados. Ver avance: --estado, o el dashboard en http://localhost:8000")
        return 0

    while True:
        st = con_retry(lambda: stub.GetStatus(pb.StatusRequest(job_ids=ids_todos), timeout=10), "GetStatus")
        c = resumen(st.jobs)
        print(f"[{time.time() - t0:7.1f}s] pendiente={c['pendiente']} corriendo={c['corriendo']} "
              f"terminado={c['terminado']} fallido={c['fallido']} reasignados={c['reasignados']}", flush=True)
        if st.jobs and all(j.state in TERMINALES for j in st.jobs):
            break
        time.sleep(args.intervalo)
    total = time.time() - t0
    por_id = {j.job_id: j for j in st.jobs}

    print(f"\nlote terminado en {total:.1f} s (desde el primer envío)")
    for i, envio in enumerate(lote["envios"]):
        ids = [t["job_id"] for t in trabajos if t["envio"] == i]
        res = [(jid, json.loads(por_id[jid].metrics_json or "{}")) for jid in ids
               if jid in por_id and por_id[jid].state == "terminado"]
        mejor, valor = elegir_mejor(envio["model_type"], res)
        if len(ids) > 1:
            print(f"  mejor {envio['model_type']}: {mejor} (criterio de validación = {valor})")

    if not args.sin_csv:
        fecha = time.strftime("%Y-%m-%d %H:%M:%S")
        filas = []
        for t in trabajos:
            j = por_id.get(t["job_id"])
            met = json.loads(j.metrics_json or "{}") if j else {}
            filas.append({"fecha": fecha, "lote": lote.get("nombre"), "id_ref": t["id_ref"], "job_id": t["job_id"],
                          "modelo": t["model_type"], "config": json.dumps(t["config"]), "seed": t["seed"],
                          "data_version": dv, "estado": j.state if j else "?", "nodo": j.node_id if j else "",
                          "intentos": j.attempts if j else 0, "reasignado": j.reassigned if j else 0,
                          "segundos": met.pop("segundos_entrenamiento", ""), "metricas": json.dumps(met)})
        ruta = os.path.join(args.salida, "bitacora_resultados.csv")
        agregar_csv(ruta, COLUMNAS_BITACORA, filas)
        print(f"resultados añadidos a {ruta}")
    return 0 if all(j.state == "terminado" for j in st.jobs) else 1


if __name__ == "__main__":
    sys.exit(main())
