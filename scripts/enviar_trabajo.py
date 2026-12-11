"""Envía UN trabajo al coordinador (sirve para probar la idempotencia).

Ejemplo (dentro del contenedor "herramientas"):
  python scripts/enviar_trabajo.py --veces 2
Debe imprimir el MISMO job_id las dos veces y el coordinador lo corre una sola vez.

Para otra configuración sin pelear con las comillas de PowerShell, usar un archivo:
  python scripts/enviar_trabajo.py --modelo lineal --config-archivo mi_config.json
"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cliente_comun import con_retry, conectar, data_version_local  # noqa: E402

CONFIG_POR_DEFECTO = '{"capas":[16],"lr":0.01,"epochs":8,"batch_size":64,"normalizar":true,"objetivo":"puntos_lidar"}'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--coordinador", default=os.environ.get("COORDINATOR_ADDR", "coordinator:50051"))
    ap.add_argument("--modelo", default="mlp")
    ap.add_argument("--config", default=CONFIG_POR_DEFECTO)
    ap.add_argument("--config-archivo", default=None, help="leer la configuración de un archivo JSON")
    ap.add_argument("--grid", default="")
    ap.add_argument("--semilla", type=int, default=7)
    ap.add_argument("--data-version", default=None)
    ap.add_argument("--veces", type=int, default=1)
    args = ap.parse_args()

    import pipeline_pb2 as pb
    config = open(args.config_archivo, encoding="utf-8").read() if args.config_archivo else args.config
    dv = args.data_version or data_version_local(os.environ.get("DATA_DIR", "/data"), "v1.0-mini")
    stub = conectar(args.coordinador)
    req = pb.SubmitRequest(model_type=args.modelo, config_json=config, grid_json=args.grid,
                           seed=args.semilla, data_version=dv)
    ids = []
    for i in range(args.veces):
        reply = con_retry(lambda: stub.SubmitJob(req, timeout=10), "SubmitJob")
        print(f"envío {i + 1}: job_ids = {list(reply.job_ids)}", flush=True)
        ids = list(reply.job_ids)

    print("esperando resultado...")
    while True:
        st = con_retry(lambda: stub.GetStatus(pb.StatusRequest(job_ids=ids), timeout=10), "GetStatus")
        estados = {j.job_id: j.state for j in st.jobs}
        print(estados, flush=True)
        if all(s in ("terminado", "fallido") for s in estados.values()):
            for j in st.jobs:
                print(j.job_id, j.state, "nodo:", j.node_id, "intentos:", j.attempts,
                      "métricas:", json.loads(j.metrics_json or "{}"))
            break
        time.sleep(3)


if __name__ == "__main__":
    main()
