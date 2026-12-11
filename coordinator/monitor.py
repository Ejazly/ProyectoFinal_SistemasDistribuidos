"""Hilo en segundo plano del coordinador.

Cada segundo llama a Coordinador.revisar(): detecta nodos caídos (heartbeat),
trabajos con el plazo vencido (timeout), huérfanos tras un reinicio y breakers
que ya pueden probarse. Cada 5 s imprime en el log cómo va la cola.
"""
import logging
import threading

log = logging.getLogger("monitor")


def iniciar_monitor(coord, detener: threading.Event, intervalo_s=1.0, cada_resumen_s=5.0):
    def bucle():
        ultimo = 0.0
        while not detener.wait(intervalo_s):
            try:
                coord.revisar()
                ahora = coord.reloj()
                if ahora - ultimo >= cada_resumen_s:
                    ultimo = ahora
                    conteo, vivos, fin = coord.resumen()
                    if sum(conteo[e] for e in ("pendiente", "corriendo", "terminado", "fallido")):
                        log.info("cola: pendiente=%d corriendo=%d terminado=%d fallido=%d reasignados=%d | "
                                 "nodos vivos: %d %s", conteo["pendiente"], conteo["corriendo"],
                                 conteo["terminado"], conteo["fallido"], conteo["reasignados"], len(vivos), vivos)
                    if fin is not None:
                        log.info("=== TODOS LOS TRABAJOS TERMINARON (%.1f s desde la primera asignación) ===", fin)
            except Exception:  # noqa: BLE001  el monitor nunca debe morir
                log.exception("error en el monitor")

    hilo = threading.Thread(target=bucle, name="monitor", daemon=True)
    hilo.start()
    return hilo
