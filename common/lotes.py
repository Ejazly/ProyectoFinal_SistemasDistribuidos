"""Expansión de grid search y lotes de trabajos.

Lo usan el coordinador (SubmitJob), la línea base (scripts/correr_baseline.py) y
los scripts que envían trabajos, para que TODOS calculen exactamente los mismos
job_id a partir de la misma configuración.

Detalle importante que encontramos: el JSON canónico de common/job_id.py
distingue 1 de 1.0, así que {"alpha": 1} y {"alpha": 1.0} daban job_id distintos
para el mismo trabajo. Por eso, ANTES de calcular el job_id, normalizamos los
números: un float con valor entero (1.0) se convierte en int (1).
"""
import itertools
import json
import math

from common.job_id import MODELOS_VALIDOS, compute_job_id


class ErrorValidacion(ValueError):
    """Petición inválida: el coordinador la convierte en INVALID_ARGUMENT."""


def normalizar_numeros(valor):
    """1.0 -> 1 (recursivo en listas y diccionarios). No toca bool ni texto."""
    if isinstance(valor, bool):
        return valor
    if isinstance(valor, float):
        if not math.isfinite(valor):
            raise ErrorValidacion(f"número no válido en la configuración: {valor}")
        return int(valor) if valor.is_integer() else valor
    if isinstance(valor, list):
        return [normalizar_numeros(v) for v in valor]
    if isinstance(valor, dict):
        return {str(k): normalizar_numeros(v) for k, v in valor.items()}
    return valor


def _leer_json(texto, nombre):
    if texto is None or (isinstance(texto, str) and not texto.strip()):
        return {}
    if isinstance(texto, dict):
        return texto
    try:
        obj = json.loads(texto)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ErrorValidacion(f"{nombre} no es JSON válido: {exc}") from None
    if not isinstance(obj, dict):
        raise ErrorValidacion(f"{nombre} debe ser un objeto JSON ({{...}})")
    return obj


def expandir_grid(config, grid):
    """Producto cartesiano de las listas de `grid`, mezclado sobre `config`.

    Se respeta el orden de las llaves del grid (así la numeración R-01, R-02...
    de la bitácora coincide con el orden en que se encolan). Un valor que no es
    lista se trata como lista de un elemento.
    """
    config = _leer_json(config, "config_json")
    grid = _leer_json(grid, "grid_json")
    if not grid:
        return [normalizar_numeros(dict(config))]
    llaves = list(grid)
    listas = []
    for k in llaves:
        valores = grid[k] if isinstance(grid[k], list) else [grid[k]]
        if not valores:
            raise ErrorValidacion(f"el grid de '{k}' está vacío")
        listas.append(valores)
    salida = []
    for combo in itertools.product(*listas):
        c = dict(config)
        c.update(zip(llaves, combo))
        salida.append(normalizar_numeros(c))
    return salida


def trabajos_de_peticion(model_type, config, grid, seed, data_version):
    """Valida una petición y devuelve [(job_id, config), ...] sin repetidos, en orden."""
    if model_type not in MODELOS_VALIDOS:
        raise ErrorValidacion(
            f"modelo no soportado: '{model_type}'. Válidos: {', '.join(MODELOS_VALIDOS)}")
    if not data_version:
        raise ErrorValidacion("falta data_version")
    vistos, salida = set(), []
    for c in expandir_grid(config, grid):
        jid = compute_job_id(model_type, c, data_version, int(seed))
        if jid not in vistos:
            vistos.add(jid)
            salida.append((jid, c))
    return salida


# ---------------------------------------------------------------------------
# Lotes: archivos experimentos/*.json con varias peticiones
# ---------------------------------------------------------------------------
def cargar_lote(ruta):
    """Formato:
    {"nombre": "referencia", "prefijo": "R", "data_version": "v1.0-mini", "seed": 42,
     "envios": [{"model_type": "lineal", "config": {...}, "grid": {...}, "seed": 42}, ...]}
    """
    with open(ruta, encoding="utf-8") as f:
        lote = json.load(f)
    if not isinstance(lote.get("envios"), list) or not lote["envios"]:
        raise ErrorValidacion(f"{ruta}: el lote no tiene 'envios'")
    return lote


def expandir_lote(lote, data_version=None):
    """Lista de trabajos del lote, en orden, con su id de bitácora (R-01, E1-01...).

    Devuelve dicts: {id_ref, envio, job_id, model_type, config, seed, data_version}.
    """
    dv = data_version or lote.get("data_version", "v1.0-mini")
    prefijo = lote.get("prefijo", lote.get("nombre", "T"))
    salida, n = [], 0
    for i, envio in enumerate(lote["envios"]):
        seed = int(envio.get("seed", lote.get("seed", 42)))
        for jid, cfg in trabajos_de_peticion(envio["model_type"], envio.get("config", {}),
                                             envio.get("grid", {}), seed, dv):
            n += 1
            salida.append({"id_ref": f"{prefijo}-{n:02d}", "envio": i, "job_id": jid,
                           "model_type": envio["model_type"], "config": cfg, "seed": seed,
                           "data_version": dv})
    return salida


# Criterio para elegir "el mejor" de un grid: (métrica, mayor_es_mejor)
CRITERIO = {"lineal": ("rmse_val", False), "mlp": ("rmse_val", False), "cnn": ("accuracy_val", True)}


def valor_criterio(model_type, metricas):
    """Valor del criterio de validación (con respaldo en la métrica de prueba)."""
    nombre, mayor = CRITERIO[model_type]
    v = metricas.get(nombre)
    if v is None:
        v = metricas.get(nombre.replace("_val", ""))
    if v is None or (isinstance(v, float) and not math.isfinite(v)):
        return None
    return float(v)


def elegir_mejor(model_type, resultados):
    """resultados: [(job_id, metricas_dict)]. Devuelve (job_id, valor) o (None, None)."""
    nombre, mayor = CRITERIO[model_type]
    mejor = (None, None)
    for jid, met in resultados:
        v = valor_criterio(model_type, met or {})
        if v is None:
            continue
        if mejor[1] is None or (v > mejor[1] if mayor else v < mejor[1]):
            mejor = (jid, v)
    return mejor
