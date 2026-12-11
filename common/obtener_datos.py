"""Arranque del nodo: antes de empezar a pedir trabajos, el nodo obtiene sus datos
de la base de datos central y avisa en qué computadora (equipo) corre.

  python -m common.obtener_datos && python -m worker.main

- Si DATA_SERVICE_ADDR no está definida, no hace nada (el nodo usa data/ tal cual).
- Si los archivos locales ya son iguales a los de la base (mismo SHA-256), no descarga.
- Si el servicio no responde en DATA_SERVICE_ESPERA_S segundos, termina con error y
  Docker reinicia el contenedor (restart: unless-stopped), que vuelve a intentarlo.
"""
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import servicio_datos as sd  # noqa: E402

logging.basicConfig(level="INFO", format="%(asctime)s %(levelname)s [obtener_datos] %(message)s")
log = logging.getLogger("obtener_datos")


def main():
    if not sd.activo():
        log.info("sin DATA_SERVICE_ADDR: se usan los datos locales de %s", os.environ.get("DATA_DIR", "/data"))
        return 0
    data_dir = os.environ.get("DATA_DIR", "/data")
    equipo = os.environ.get("EQUIPO", "sin equipo")
    try:
        estado, bajados = sd.descargar_datos(data_dir, float(os.environ.get("DATA_SERVICE_ESPERA_S", 300)))
    except Exception as exc:  # noqa: BLE001
        log.error("no se pudieron obtener los datos de %s: %s", sd.direccion(), exc)
        return 1
    log.info("datos listos (data_version=%s, %d objetos, %d recortes); %s",
             estado.data_version, estado.objetos, estado.recortes,
             f"descargados: {', '.join(bajados)}" if bajados else "ya estaban al día")
    try:
        sd.registrar_nodo(equipo)
        log.info("nodo %s registrado en la base como parte del equipo '%s'", sd.nombre_nodo(), equipo)
    except Exception as exc:  # noqa: BLE001
        log.warning("no se pudo registrar el equipo del nodo: %s", exc)
    return 0


if __name__ == "__main__":
    sys.exit(main())
