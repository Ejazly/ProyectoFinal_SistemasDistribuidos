"""Política de despacho: qué trabajo pendiente se le da a un nodo que pide trabajo.

Patrón de consumidores competidores: el nodo PIDE (RequestJob) y dice cuántos
trabajos más de cada tipo le caben (free_slots, viene de su bulkhead). Aquí solo
se elige cuál le toca.

- "lpt" (Longest Processing Time first, por defecto): primero CNN, luego MLP y al
  final las regresiones lineales; FIFO dentro de cada tipo. Empezar por los trabajos
  largos acorta el tiempo total: los cortos rellenan los huecos al final, en lugar
  de que una CNN arranque tarde y todos los demás nodos se queden esperándola.
- "fifo": orden de llegada puro (para comparar en el experimento E5).
"""
PESO = {"cnn": 0, "mlp": 1, "lineal": 2}


def tipos_con_espacio(free_slots: dict):
    return [m for m, n in (free_slots or {}).items() if n and n > 0 and m in PESO]


def elegir(pendientes: list, free_slots: dict, despacho: str = "lpt"):
    """pendientes: filas de la tabla trabajos (ya en orden de llegada)."""
    candidatos = [t for t in pendientes if (free_slots or {}).get(t["model_type"], 0) > 0]
    if not candidatos:
        return None
    if despacho == "fifo":
        return min(candidatos, key=lambda t: t["orden"])
    return min(candidatos, key=lambda t: (PESO[t["model_type"]], t["orden"]))
