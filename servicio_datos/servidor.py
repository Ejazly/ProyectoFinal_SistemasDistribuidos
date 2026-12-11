"""Servicio de datos: la base de datos central levantada como servicio gRPC (puerto 50052).

Al arrancar carga data/ (objetos.csv, recortes.npy) en la base SQLite si cambió, y
desde ahí la sirve a los nodos de cualquier computadora. También guarda los
checkpoints y los resultados de todos los trabajos, así todo queda en la máquina
principal aunque los nodos estén en otras laptops.
"""
import json
import logging
import os
import signal
import sys
import threading
from concurrent import futures

import grpc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import datos_pb2 as pb  # noqa: E402
import datos_pb2_grpc as pb_grpc  # noqa: E402
from servicio_datos.bd import BaseDatos  # noqa: E402

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s [datos] %(message)s")
log = logging.getLogger("datos")

MAX_MENSAJE = 64 * 1024 * 1024   # checkpoints y modelos de hasta 64 MB en un solo mensaje


class Servicio(pb_grpc.DatosServicer):
    def __init__(self, bd: BaseDatos):
        self.bd = bd

    def Salud(self, req, ctx):
        v = self.bd.version()
        r = self.bd.resumen()
        sha = {n: (self.bd.info_archivo(n) or ("", 0))[0] for n in ("objetos.csv", "recortes.npy", "VERSION.json")}
        return pb.EstadoDatos(listo=v is not None, data_version=v[0] if v else "",
                              objetos=r["tablas"]["objetos"], recortes=r["tablas"]["recortes"], sha256=sha)

    def DescargarArchivo(self, req, ctx):
        try:
            for datos, total in self.bd.leer_archivo(req.nombre):
                if not ctx.is_active():
                    return
                yield pb.Trozo(datos=datos, total=total)
        except KeyError:
            ctx.abort(grpc.StatusCode.NOT_FOUND, f"no existe el archivo '{req.nombre}' en la base")
        log.info("archivo %s enviado a %s", req.nombre, ctx.peer())

    def RegistrarNodo(self, req, ctx):
        self.bd.registrar_nodo(req.nodo, req.equipo or "sin equipo", req.plataforma)
        log.info("nodo %s registrado en el equipo '%s' (%s)", req.nodo, req.equipo, req.plataforma)
        return pb.Confirmacion(aceptado=True)

    def GuardarCheckpoint(self, req, ctx):
        ok = self.bd.guardar_checkpoint(req.job_id, req.epoca, req.nodo, req.datos)
        return pb.Confirmacion(aceptado=ok, mensaje="" if ok else "ya había un checkpoint igual o más nuevo")

    def ObtenerCheckpoint(self, req, ctx):
        fila = self.bd.obtener_checkpoint(req.job_id)
        if fila is None:
            return pb.Checkpoint(job_id=req.job_id, existe=False)
        epoca, nodo, datos = fila
        return pb.Checkpoint(job_id=req.job_id, epoca=epoca, nodo=nodo, datos=datos, existe=True)

    def GuardarResultado(self, req, ctx):
        ok = self.bd.guardar_resultado(req.job_id, req.metrics_json, req.nodo, req.nombre_modelo, req.modelo)
        if ok:
            log.info("[%s] resultado guardado (nodo %s, modelo %d bytes)", req.job_id, req.nodo, len(req.modelo))
        return pb.Confirmacion(aceptado=ok, mensaje="" if ok else "duplicado: ya había un resultado")

    def ListarResultados(self, req, ctx):
        return pb.ListaResultados(filas=[
            pb.FilaResultado(job_id=j, metrics_json=m or "", nodo=n or "", bytes_modelo=b or 0, guardado_en=g or 0)
            for j, m, n, b, g in self.bd.listar_resultados()])

    def Resumen(self, req, ctx):
        r = self.bd.resumen()
        return pb.ResumenBD(
            data_version=r["data_version"], bytes_total=r["bytes_total"], ruta=r["ruta"],
            tablas=[pb.ConteoTabla(tabla=t, filas=n) for t, n in r["tablas"].items()],
            objetos_por_split=r["objetos_por_split"], recortes_por_grupo=r["recortes_por_grupo"],
            nodos=[pb.NodoEquipo(nodo=n, equipo=e or "", plataforma=p or "") for n, e, p in r["nodos"]])


def main():
    ruta = os.environ.get("BD_PATH", "/bd/datos.db")
    data_dir = os.environ.get("DATA_DIR", "/data")
    puerto = int(os.environ.get("PORT", 50052))
    bd = BaseDatos(ruta)
    if os.path.exists(os.path.join(data_dir, "VERSION.json")):
        if not bd.importar(data_dir, log=log.info):
            log.info("la base ya tiene la versión de %s; no se importa de nuevo", data_dir)
    elif bd.version() is None:
        log.warning("no hay datos en %s ni en la base: prepara los datos primero (scripts/preparar_datos.py)", data_dir)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16),
                         options=[("grpc.max_send_message_length", MAX_MENSAJE),
                                  ("grpc.max_receive_message_length", MAX_MENSAJE)])
    pb_grpc.add_DatosServicer_to_server(Servicio(bd), server)
    server.add_insecure_port(f"[::]:{puerto}")
    server.start()
    log.info("servicio de datos escuchando en :%d | base %s | %s", puerto, ruta,
             json.dumps(bd.resumen()["tablas"]))
    detener = threading.Event()

    def apagar(signum, _frame):
        log.info("señal %s: apagando", signum)
        detener.set()
        server.stop(grace=3)

    signal.signal(signal.SIGTERM, apagar)
    signal.signal(signal.SIGINT, apagar)
    server.wait_for_termination()
    bd.cerrar()


if __name__ == "__main__":
    main()
