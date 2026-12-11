# Servidor distribuido de pipelines de entrenamiento (nuScenes)

Coordinador gRPC con cola persistente en SQLite, nodos Docker que piden trabajo desde una o varias computadoras, una base de datos central servida por gRPC y un dashboard en tiempo real, para entrenar regresión lineal, MLP y CNN sobre nuScenes mini en CPU.

La explicación completa (antecedentes, arquitectura, middleware, patrones, tolerancia a fallos, bases de datos, datos, medición y bitácora) está en **[`docs/Documentacion_Proyecto.md`](docs/Documentacion_Proyecto.md)** (también en `.docx` y `.pdf`).

## Requisitos

- Docker Desktop o Docker Engine con Compose v2. Para 4 nodos: 8 CPU y unos 14 GB de RAM asignados a Docker.
- nuScenes **v1.0-mini** descomprimido (con `v1.0-mini/` y `samples/`).
- Python 3.10+ en el equipo solo para `scripts/medir.py`.

## Levantar desde cero

```powershell
Set-Content .env "NUSCENES_DIR=C:/datos/nuscenes-mini"     # dónde está nuScenes mini
docker compose build                                        # la 1.ª vez tarda (PyTorch)
docker compose --profile datos run --rm preparar            # una sola vez -> data/
#   sin nuScenes:  docker compose --profile datos run --rm preparar --sintetico

docker compose up -d --scale worker=4                       # o worker=2, worker=1
docker compose ps                                           # los worker deben decir "healthy"
docker compose run --rm herramientas python scripts/enviar_referencia.py --esperar
```

- Dashboard: <http://localhost:8000>
- Resultados: `results/<job_id>/metrics.json` y el modelo
- Estado: `docker compose run --rm herramientas python scripts/enviar_referencia.py --estado` o `docker compose logs -f coordinator`

Apagar y dejar todo limpio:

```powershell
docker compose down -v
docker compose run --rm limpiar
```

## Medición

```powershell
docker compose run --rm baseline python scripts/correr_baseline.py --solo cnn --uno     # calibrar: CNN >= 60 s
docker compose run --rm baseline python scripts/correr_baseline.py --repeticiones 3     # T_base
python scripts/medir.py --nodos 1 2 4 --repeticiones 3 --grafica                       # T_distribuido
docker compose run --rm herramientas python scripts/comparar_metricas.py               # métricas local vs distribuido
```

Experimentos propios (cada uno añade filas a `reportes/bitacora_resultados.csv`):

```powershell
docker compose run --rm herramientas python scripts/enviar_referencia.py --lote experimentos/E1_normalizar.json --esperar
docker compose run --rm herramientas python scripts/enviar_referencia.py --lote experimentos/E2_log_objetivo.json --esperar
docker compose run --rm herramientas python scripts/enviar_referencia.py --lote experimentos/E3_cnn_arquitectura.json --esperar
docker compose run --rm herramientas python scripts/enviar_referencia.py --lote experimentos/E4_semillas.json --esperar
python scripts/medir.py --nodos 4 --repeticiones 3 --etiqueta E5-a
python scripts/medir.py --nodos 4 --repeticiones 3 --etiqueta E5-b --env DESPACHO=fifo
python scripts/medir.py --nodos 4 --repeticiones 3 --etiqueta E5-c --env SLOTS_CNN=2
```

## Demostración en vivo

| Demo | Comandos |
|---|---|
| 1. Caída de un nodo | Con la referencia corriendo: `docker stop <node_id>` (el `node_id` aparece en el dashboard) |
| 2. Envío repetido | `docker compose run --rm herramientas python scripts/enviar_trabajo.py --veces 2` |
| 3. Nodo lento | `$env:TIMEOUT_CNN_S="60"; docker compose up -d --scale worker=2` → `docker update --cpus 0.1 <node_id>` → `docker compose run --rm herramientas python scripts/enviar_referencia.py --lote experimentos/demo_lento.json --esperar` |
| 4. Caída del coordinador | `docker compose kill coordinator` → esperar ~20 s → `docker compose start coordinator` |

Qué debe verse en cada una: sección 8.3 de la documentación.

## Base de datos: dónde está y cómo verla

Hay dos bases SQLite, las dos en la máquina principal (la Mac de Johann) y dentro de volúmenes de Docker, por eso **no vienen en el zip**: se crean solas al levantar el sistema.

| Base | Archivo (volumen) | Código | Qué guarda |
|---|---|---|---|
| Del coordinador | `/state/coordinador.db` (`coord_state`) | `coordinator/store.py` | Cola de trabajos, estado, nodos, grids, eventos |
| Central | `/bd/datos.db` (`bd_datos`) | `servicio_datos/bd.py`, servida por gRPC en el puerto 50052 (`proto/datos.proto`) | Datos de nuScenes, checkpoints, resultados, qué nodo corre en qué computadora |

```powershell
docker compose run --rm herramientas python scripts/ver_bd.py --resultados        # resumen
docker compose exec datos python servicio_datos/sql.py --tablas                   # tablas de la central
docker compose exec datos python servicio_datos/sql.py "SELECT job_id, epoca, nodo FROM checkpoints"
docker compose exec datos python servicio_datos/sql.py --bd coordinador "SELECT state, COUNT(*) FROM trabajos GROUP BY state"
docker compose exec datos python servicio_datos/sql.py --copia /tmp/datos.db; docker compose cp datos:/tmp/datos.db ./datos.db
```

`sql.py` abre las bases en solo lectura. Ojo: `docker compose down -v` borra las dos bases; para apagar sin perderlas, `docker compose down`.

## Tres computadoras (Mac de Johann + laptops de Axel y Jazmin)

En la Mac (coordinador, base, dashboard y 2 workers):

```bash
ipconfig getifaddr en0                       # IP de la Mac
docker compose up -d --scale worker=2
```

En cada laptop (no necesita `data/` ni nuScenes: los descarga de la base):

```powershell
docker compose build worker
Test-NetConnection <IP de la Mac> -Port 50051; Test-NetConnection <IP de la Mac> -Port 50052
$env:COORDINATOR_ADDR = "<IP de la Mac>:50051"
$env:DATA_SERVICE_ADDR = "<IP de la Mac>:50052"
$env:EQUIPO = "Laptop de Axel"               # o "Laptop de Jazmin"
docker compose up -d --no-deps --scale worker=2 worker
```

En la Mac: dashboard en <http://localhost:8000> (las tres computadoras aparecen por separado), luego `enviar_referencia.py --esperar` y al final `comparar_metricas.py --fuente bd`. Pasos completos, firewall y la demo de caída entre computadoras: sección 8.4 de la documentación.

## Pruebas

```powershell
docker compose run --rm herramientas python -m unittest discover -s tests -v
```

63 pruebas: `test_nodo.py` (14), `test_coordinador.py` (24), `test_pipelines.py` (12), `test_dashboard.py` (5), `test_servicio_datos.py` (8).

## Estructura

```
proto/*.proto            contratos gRPC         common/      job_id, lotes y cliente de la base
coordinator/             coordinador real        worker/      nodo
pipelines/               lineal, mlp, cnn        dashboard/   dashboard en tiempo real
servicio_datos/          base de datos central (SQLite por gRPC) y consultas SQL
scripts/                 datos, línea base, envío, medición, comparación
experimentos/            lotes JSON (referencia, E1-E4, demo_lento)
docker/                  Dockerfiles             tests/       pruebas
docs/                    documentación y diagramas
```
