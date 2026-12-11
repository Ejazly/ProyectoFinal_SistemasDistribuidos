"""Cliente del servicio de datos (la base de datos central). Lo usan los nodos y los scripts.

Si la variable DATA_SERVICE_ADDR no está definida, todas las funciones no hacen
nada: el sistema funciona igual que antes, leyendo data/ y guardando en carpetas.

El servicio de datos es otra dependencia que puede fallar, así que cada llamada
lleva plazo (timeout), reintentos con backoff y jitter, y antes de descargar se
consulta su health check (Salud).
"""
import hashlib
import json
import logging
import os
import platform
import random
import socket
import time

log = logging.getLogger("servicio_datos")

ARCHIVOS = ("objetos.csv", "recortes.npy", "VERSION.json")
MAX_MENSAJE = 64 * 1024 * 1024
PASAJEROS = {"UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED", "ABORTED"}
_stub = None


def direccion():
    return os.environ.get("DATA_SERVICE_ADDR", "").strip()


def activo():
    return bool(direccion())


def nombre_nodo():
    return os.environ.get("NODE_ID") or socket.gethostname()


def _cliente():
    global _stub
    if _stub is None:
        import grpc
        import datos_pb2_grpc as pb_grpc
        canal = grpc.insecure_channel(direccion(), options=[("grpc.max_send_message_length", MAX_MENSAJE),
                                                           ("grpc.max_receive_message_length", MAX_MENSAJE)])
        _stub = pb_grpc.DatosStub(canal)
    return _stub


def _con_retry(fn, que, intentos=5, base=0.5, tope=8.0):
    import grpc
    for i in range(intentos):
        try:
            return fn()
        except grpc.RpcError as exc:
            if exc.code().name not in PASAJEROS or i == intentos - 1:
                raise
            espera = random.uniform(0, min(tope, base * 2 ** i))
            log.warning("%s: %s; reintento en %.1fs", que, exc.code().name, espera)
            time.sleep(espera)


def _sha256(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


# ---------------------------------------------------------------- datos
def esperar_servicio(max_espera_s=300):
    """Health check: espera a que el servicio responda y tenga datos cargados."""
    import grpc
    import datos_pb2 as pb
    t0, i = time.time(), 0
    while True:
        try:
            estado = _cliente().Salud(pb.Vacio(), timeout=5)
            if estado.listo:
                return estado
            log.info("el servicio de datos todavía no tiene datos cargados")
        except grpc.RpcError as exc:
            log.warning("servicio de datos no disponible (%s)", exc.code().name)
        if time.time() - t0 > max_espera_s:
            raise TimeoutError(f"el servicio de datos en {direccion()} no respondió en {max_espera_s} s")
        time.sleep(random.uniform(0, min(10.0, 0.5 * 2 ** i)))
        i += 1


def descargar_datos(data_dir, max_espera_s=300):
    """Deja en data_dir los mismos archivos que tiene la base. Solo descarga los que faltan
    o cambiaron (compara SHA-256), y escribe cada uno de forma atómica."""
    import datos_pb2 as pb
    estado = esperar_servicio(max_espera_s)
    os.makedirs(data_dir, exist_ok=True)
    descargados = []
    for nombre in ARCHIVOS:
        ruta = os.path.join(data_dir, nombre)
        esperado = estado.sha256.get(nombre, "")
        if os.path.exists(ruta) and _sha256(ruta) == esperado:
            continue
        tmp = f"{ruta}.descarga-{socket.gethostname()}-{os.getpid()}"
        h = hashlib.sha256()

        def bajar():
            with open(tmp, "wb") as f:
                for trozo in _cliente().DescargarArchivo(pb.PedidoArchivo(nombre=nombre), timeout=600):
                    f.write(trozo.datos)
                    h.update(trozo.datos)

        t0 = time.time()
        _con_retry(bajar, f"descarga de {nombre}")
        if h.hexdigest() != esperado:
            os.remove(tmp)
            raise IOError(f"{nombre} llegó corrupto (SHA-256 distinto)")
        os.replace(tmp, ruta)
        log.info("descargado %s (%.1f MB en %.1f s)", nombre, os.path.getsize(ruta) / 1e6, time.time() - t0)
        descargados.append(nombre)
    return estado, descargados


def registrar_nodo(equipo):
    import datos_pb2 as pb
    _con_retry(lambda: _cliente().RegistrarNodo(
        pb.InfoNodo(nodo=nombre_nodo(), equipo=equipo, plataforma=platform.machine()), timeout=5), "registro")


# ---------------------------------------------------------------- checkpoints
ARCHIVO_EPOCA = "epoca.txt"


def subir_checkpoint(checkpoint_dir, epoca):
    """Después de guardar el checkpoint local, se manda una copia a la base (mejor esfuerzo:
    si falla, el entrenamiento sigue; solo se pierde poder continuar en otra computadora)."""
    with open(os.path.join(checkpoint_dir, ARCHIVO_EPOCA), "w") as f:
        f.write(str(epoca))
    if not activo():
        return False
    import datos_pb2 as pb
    from pipelines.utils import CHECKPOINT_FILE
    try:
        with open(os.path.join(checkpoint_dir, CHECKPOINT_FILE), "rb") as f:
            datos = f.read()
        r = _con_retry(lambda: _cliente().GuardarCheckpoint(pb.Checkpoint(
            job_id=os.path.basename(os.path.normpath(checkpoint_dir)), epoca=int(epoca), datos=datos,
            nodo=nombre_nodo()), timeout=15), "subir checkpoint", intentos=3)
        return r.aceptado
    except Exception as exc:  # noqa: BLE001
        log.warning("no se pudo subir el checkpoint a la base: %s", exc)
        return False


def traer_checkpoint(checkpoint_dir):
    """Antes de cargar el checkpoint local: si la base tiene uno más avanzado (por ejemplo,
    de un nodo de otra computadora que se cayó), se descarga y reemplaza al local."""
    if not activo():
        return False
    import datos_pb2 as pb
    from pipelines.utils import CHECKPOINT_FILE
    try:
        local = 0
        ruta_epoca = os.path.join(checkpoint_dir, ARCHIVO_EPOCA)
        if os.path.exists(ruta_epoca) and os.path.exists(os.path.join(checkpoint_dir, CHECKPOINT_FILE)):
            local = int(open(ruta_epoca).read().strip() or 0)
        job_id = os.path.basename(os.path.normpath(checkpoint_dir))
        r = _con_retry(lambda: _cliente().ObtenerCheckpoint(pb.PedidoTrabajo(job_id=job_id), timeout=15),
                       "traer checkpoint", intentos=3)
        if not r.existe or r.epoca <= local:
            return False
        os.makedirs(checkpoint_dir, exist_ok=True)
        final = os.path.join(checkpoint_dir, CHECKPOINT_FILE)
        tmp = f"{final}.tmp-base"
        with open(tmp, "wb") as f:
            f.write(r.datos)
        os.replace(tmp, final)
        with open(ruta_epoca, "w") as f:
            f.write(str(r.epoca))
        log.info("[%s] checkpoint de la época %d traído de la base (lo guardó %s)", job_id, r.epoca, r.nodo)
        return True
    except Exception as exc:  # noqa: BLE001
        log.warning("no se pudo consultar el checkpoint en la base: %s", exc)
        return False


# ---------------------------------------------------------------- resultados
def guardar_resultado(checkpoint_dir, metricas, out_dir):
    """Al terminar, el pipeline guarda métricas y modelo en la base (uno por job_id)."""
    if not activo():
        return False
    import datos_pb2 as pb
    try:
        job_id = os.path.basename(os.path.normpath(checkpoint_dir))
        nombre, modelo = "", b""
        for candidato in ("model.pt", "model.joblib"):
            ruta = os.path.join(out_dir, candidato)
            if os.path.exists(ruta):
                nombre = candidato
                with open(ruta, "rb") as f:
                    modelo = f.read()
                break
        r = _con_retry(lambda: _cliente().GuardarResultado(pb.Resultado(
            job_id=job_id, metrics_json=json.dumps(metricas, ensure_ascii=False), modelo=modelo,
            nombre_modelo=nombre, nodo=nombre_nodo()), timeout=30), "guardar resultado", intentos=3)
        return r.aceptado
    except Exception as exc:  # noqa: BLE001
        log.warning("no se pudo guardar el resultado en la base: %s", exc)
        return False


# ---------------------------------------------------------------- consultas
def resumen(timeout=5):
    import datos_pb2 as pb
    return _cliente().Resumen(pb.Vacio(), timeout=timeout)


def listar_resultados(timeout=10):
    import datos_pb2 as pb
    return _cliente().ListarResultados(pb.Vacio(), timeout=timeout).filas
