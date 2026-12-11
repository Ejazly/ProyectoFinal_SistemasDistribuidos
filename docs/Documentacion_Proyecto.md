---
title: "Servidor distribuido de pipelines de entrenamiento sobre nuScenes"
subtitle: "Documentación del proyecto final"
---

# Resumen ejecutivo

Construimos un sistema que recibe peticiones para entrenar tres tipos de modelos (regresión lineal, MLP y CNN) sobre la versión mini de nuScenes y las reparte entre varios nodos que corren en contenedores Docker, en una o en varias computadoras. Todo se comunica por gRPC, corre solo en CPU y sigue funcionando aunque un nodo se caiga, se vuelva lento, alguien mande dos veces el mismo trabajo o incluso se caiga el coordinador.

La idea central es sencilla: un **coordinador** guarda la cola de trabajos en su base de datos y los **nodos le piden trabajo** cuando tienen espacio. Cada trabajo tiene un identificador (`job_id`) que se calcula a partir de su contenido, así que repetir o reasignar un trabajo nunca produce dos resultados. Una **base de datos central**, servida por gRPC desde la Mac de Johann, guarda los datos de nuScenes que descargan los nodos de las tres computadoras, el último checkpoint de cada trabajo y los resultados. Mientras tanto, un **dashboard** muestra en vivo qué hace cada nodo de cada computadora.

**Resultado principal.** Con los datos reales de nuScenes mini, los 34 trabajos del conjunto de referencia tardaron en promedio 1 036.8 s en secuencia (T_base) y 671.6 s con 4 nodos: una **reducción del 35.2 %**. En las 9 corridas distribuidas no hubo ningún trabajo fallido ni reasignado, y los 34 resultados del sistema distribuido fueron idénticos a los de la línea base.

**Qué entregamos**

| Pieza | Dónde está |
|------------------------------------------|--------------------------------------|
| Coordinador (cola persistente, heartbeat, plazos, reasignación, breaker, eventos) | `coordinator/` |
| Nodos (bulkhead, heartbeat, retry, ejecución aislada, checkpoints, escritura atómica) | `worker/` |
| Servicio de datos y base de datos central | `servicio_datos/`, `proto/datos.proto`, `common/servicio_datos.py` |
| Pipelines reales y preparación de datos | `pipelines/`, `scripts/preparar_datos.py` |
| Línea base, envío de lotes, medición, consulta de la base y comparación de métricas | `scripts/` |
| Lotes de trabajos (referencia y experimentos) | `experimentos/*.json` |
| Dashboard en tiempo real (punto extra) | `dashboard/` |
| Contenedores | `docker/*.Dockerfile`, `docker-compose.yml` |
| Pruebas automáticas (63 pruebas) | `tests/` |

**Cómo nos dividimos el trabajo**

Seguimos el plan "contrato primero, trabajo en paralelo, integrar al final". Primero, entre los tres, acordamos el contrato: el archivo `proto/pipeline.proto`, la interfaz de los pipelines (`pipelines/__init__.py`), el cálculo del `job_id` (`common/job_id.py`) y los estados de un trabajo. Después cada quien avanzó en su fase sin esperar a los demás:

| Fase | Responsable | Qué construyó | Cómo lo probó sin los demás |
|----------------|-------------|------------------------------------------|--------------------------------|
| Fase 1 · Coordinador | Axel | Cola y grid search, idempotencia, heartbeat, plazos, reasignación, estado en disco, circuit breaker, eventos | Pruebas con reloj simulado sobre `coordinator/nucleo.py` |
| Fase 2 · Nodos y Docker | Jazmin | Imagen de nodo, worker, bulkhead, retry, checkpoints, escritura atómica, `docker-compose.yml` | Un pipeline falso (`pipelines/fake.py`) que solo hace `sleep` |
| Fase 3 · Datos y modelos | Johann | `objetos.csv`, `recortes.npy`, partición por escena, `lineal.py`, `mlp.py`, `cnn.py`, línea base | Datos sintéticos (`--sintetico`) y la línea base sin el sistema |

**Lo que hicimos entre los tres:** el contrato inicial, la integración de las tres fases, el servicio de datos con la base central, el dashboard, la corrida con las tres computadoras, las mediciones de tiempo, los experimentos propios, el ensayo de las demostraciones y esta documentación.

# 1. Antecedentes

Antes de explicar el sistema conviene tener claros los términos que usamos en todo el documento. En cada tabla, la última columna dice dónde aparece ese concepto en nuestro proyecto.

## 1.1 ¿Qué es un sistema distribuido y por qué lo necesitamos?

Un **sistema distribuido** es un conjunto de programas que corren en varias computadoras (o contenedores), se comunican por la red y trabajan juntos como si fueran uno solo. Nosotros lo necesitamos por dos razones. La primera es el **tiempo**: entrenar 34 modelos uno tras otro tarda unos 17 minutos en una laptop, y si varios nodos entrenan a la vez se termina antes. La segunda es la **confiabilidad**: si una de las computadoras falla a mitad del trabajo, el sistema debe darse cuenta y seguir sin perder ni duplicar resultados.

El paralelismo que buscamos es **entre trabajos**: cada nodo entrena un modelo completo con una configuración. No partimos el entrenamiento de un solo modelo entre varias computadoras.

## 1.2 Sistemas distribuidos

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| Nodo (worker) | Una computadora o contenedor que ejecuta trabajos | Cada contenedor `worker`; puede haber varios por computadora |
| Coordinador | El componente que recibe las peticiones, guarda la cola y reparte el trabajo | `coordinator/`, en la Mac |
| Trabajo (job) | Una unidad de trabajo: un pipeline con una configuración concreta | Por ejemplo, una MLP con capas [64,32], lr 0.01 y 20 épocas |
| Cola de trabajos | La lista de trabajos pendientes, en orden | Tabla `trabajos` de la base del coordinador |
| Pipeline | Los pasos de un entrenamiento: cargar datos, entrenar, evaluar y guardar el modelo | `pipelines/lineal.py`, `mlp.py` y `cnn.py` |
| Tolerancia a fallos | La capacidad de seguir funcionando aunque falle una parte | Nodo caído, nodo lento, coordinador caído (sección 5) |
| Punto único de falla | Una pieza que, si se cae, tumba todo el sistema | El coordinador; por eso guarda su estado en disco y se recupera solo |
| Paralelismo | Hacer varias cosas al mismo tiempo | Hasta 4 trabajos por nodo y varios nodos a la vez |

## 1.3 Contenedores y Docker

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| Contenedor | Un programa empaquetado con todo lo que necesita (Python, bibliotecas), aislado del resto de la computadora | Coordinador, workers, servicio de datos y dashboard |
| Imagen | La "plantilla" a partir de la cual se crea un contenedor | `pipelines-nodo:1.0`, construida con `docker/node.Dockerfile` |
| Dockerfile | El archivo con las instrucciones para construir una imagen | Carpeta `docker/` |
| Docker Compose | La herramienta que levanta varios contenedores juntos a partir de un archivo | `docker-compose.yml`; `--scale worker=4` crea 4 workers |
| Volumen | Un espacio de disco que sobrevive aunque el contenedor se borre, o que se comparte entre contenedores | `./data`, `./checkpoints`, `./results` y los volúmenes `coord_state` y `bd_datos` |
| Red de Docker | Una red interna donde los contenedores se encuentran por nombre | El worker llega al coordinador como `coordinator:50051` |
| Límite de recursos | Máximo de CPU y memoria que puede usar un contenedor | 2 CPU y 3 GB por worker |
| Health check | Una revisión periódica que Docker hace para saber si un contenedor está sano | `GET /health` del worker; el servicio de datos responde `Salud` |

## 1.4 Comunicación entre componentes

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| RPC (llamada a procedimiento remoto) | Llamar una función que en realidad se ejecuta en otra computadora, como si fuera local | El worker llama `RequestJob(...)` y el coordinador la ejecuta |
| gRPC | Una biblioteca de RPC: a partir de un contrato genera el código de cliente y servidor | Toda la comunicación entre componentes |
| Contrato (`.proto`) | El archivo que define las funciones y los mensajes que se pueden intercambiar | `proto/pipeline.proto` (coordinador) y `proto/datos.proto` (base de datos) |
| Protocol Buffers | El formato binario compacto en el que gRPC manda los mensajes | Los mensajes `JobAssignment`, `Checkpoint`, etc. |
| HTTP/2 | El protocolo de red sobre el que viaja gRPC; permite varias llamadas por una sola conexión | Puertos 50051 (coordinador) y 50052 (datos) |
| Streaming | Una llamada que, en vez de una sola respuesta, va mandando respuestas conforme ocurren | `StreamEvents` al dashboard; `DescargarArchivo` en trozos |
| Middleware | La capa de software entre el programa y la red que esconde los detalles de la comunicación | gRPC (sección 3.2) |
| Comunicación síncrona / asíncrona | Síncrona: quien llama espera la respuesta. Asíncrona: manda y sigue con lo suyo | Síncrona: `RequestJob`. Asíncrona: el flujo de eventos |
| Comunicación persistente / transitoria | Persistente: el mensaje se guarda hasta que el receptor lo reciba. Transitoria: si el receptor no está, se pierde | gRPC es transitoria; lo compensamos con reintentos, *outbox* y bases de datos |
| *Pull* / *push* | *Pull*: el receptor pide. *Push*: el emisor empuja | Los nodos piden trabajo (*pull*); el coordinador empuja eventos (*push*) |
| Publicar-suscribir | Un emisor publica eventos y todos los suscritos los reciben | El coordinador publica; el dashboard se suscribe |
| Server-Sent Events (SSE) | Una conexión HTTP que se queda abierta para que el servidor mande cambios al navegador | El dashboard se actualiza solo, sin recargar |
| Dirección IP y puerto | La IP identifica a una computadora en la red; el puerto, al programa dentro de ella | La Mac en `192.168.x.x`, coordinador en el puerto 50051 |

## 1.5 Patrones de tolerancia a fallos

Un **patrón de diseño** es una solución conocida a un problema que se repite. Estos son los que aplicamos; en la sección 4 explicamos cómo los implementamos.

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| Heartbeat (latido) | Un aviso periódico de "sigo vivo". Si faltan varios seguidos, se asume que el emisor se cayó | Cada nodo late cada 2 s; con 3 latidos perdidos (~6 s) se declara caído |
| Timeout (plazo) | El tiempo máximo que se espera una respuesta o un trabajo | 5 s por llamada; 120, 900 y 1 800 s para lineal, MLP y CNN |
| Retry (reintento) | Volver a intentar una operación que falló por una causa pasajera | Llamadas gRPC y descargas de la base |
| Backoff exponencial | Esperar cada vez más entre reintentos (0.5 s, 1 s, 2 s, 4 s…) | `worker/retry.py`, `common/servicio_datos.py` |
| Jitter | Agregar un poco de azar a la espera, para que no reintenten todos al mismo tiempo | La espera es un número al azar entre 0 y el tope |
| Idempotencia | Que repetir una operación deje el mismo resultado que hacerla una vez | Un trabajo repetido o reasignado produce un solo resultado |
| Hash | Una "huella" de un dato: el mismo dato siempre da la misma huella | El `job_id` es un hash SHA-256 del modelo, la configuración, los datos y la semilla |
| Checkpoint | Una copia del estado de un entrenamiento que permite continuar desde ahí | Se guarda en cada época, en disco y en la base central |
| Escritura atómica | Escribir a un archivo temporal y renombrarlo al final, para que nadie vea un archivo a medias | Resultados, checkpoints y descargas de datos |
| Bulkhead | Dividir los recursos en compartimentos para que la saturación de uno no afecte a los demás | 4 lineales, 2 MLP o 1 CNN a la vez por nodo; dashboard en su propio contenedor |
| Consumidores competidores | Los trabajadores piden trabajo cuando están libres, en lugar de que se los repartan | `RequestJob`: el nodo más libre toma más trabajos |
| Circuit breaker | Dejar de usar un componente que falla seguido y probarlo otra vez después de un rato | Un nodo con 3 fallos seguidos no recibe trabajo durante 60 s |

## 1.6 Bases de datos

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| Base de datos | Un programa o archivo que guarda información organizada y permite consultarla | Dos bases: la del coordinador y la central (sección 6) |
| SQLite | Una base de datos completa que vive en un solo archivo y viene incluida en Python | `coordinador.db` y `datos.db` |
| Tabla, fila, columna | La información se guarda en tablas; cada fila es un registro y cada columna un dato | Tabla `trabajos`: una fila por trabajo, con su estado, nodo y métricas |
| Transacción | Un grupo de cambios que se aplica completo o no se aplica nada | Cada cambio de estado de un trabajo |
| WAL (*write-ahead log*) | Un modo de SQLite que escribe primero los cambios en un registro aparte; es más seguro ante caídas | Las dos bases lo usan |
| BLOB | Un dato binario guardado dentro de la base (una imagen, un archivo) | Los recortes de imagen, los checkpoints y los modelos |
| Base de datos como servicio | Una base a la que los demás acceden por la red, a través de un servicio, y no abriendo el archivo | El servicio de datos (puerto 50052) |

## 1.7 Datos y aprendizaje automático

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| nuScenes | Un conjunto de datos público de conducción autónoma, con cámaras, lidar, radar y objetos anotados | Versión mini: 10 escenas de unos 20 segundos |
| Escena | Una grabación continua de unos 20 segundos | Se usan para partir los datos (sección 7.2) |
| Lidar / radar | Sensores que miden distancias con láser y con ondas de radio; cada medición es un "punto" | Predecimos cuántos puntos de lidar caen en cada objeto |
| Recorte | El pedazo de la foto de la cámara donde aparece el objeto | `recortes.npy`, de 64 × 64 píxeles |
| Partición train / val / test | Separar los datos en entrenamiento (aprender), validación (elegir la mejor configuración) y prueba (medir al final) | Por escena, nunca al azar |
| Regresión lineal, Ridge, Lasso | Predecir un número como suma ponderada de las entradas. Ridge y Lasso agregan una penalización (`alpha`) para que los pesos no crezcan de más | `pipelines/lineal.py` |
| MLP | Red neuronal de capas totalmente conectadas; capta relaciones no lineales | `pipelines/mlp.py` |
| CNN | Red neuronal convolucional: aprende filtros que detectan formas en imágenes | `pipelines/cnn.py` |
| Hiperparámetro | Un ajuste que se elige antes de entrenar | Capas, tasa de aprendizaje, épocas, filtros, tamaño de imagen |
| Grid search | Probar todas las combinaciones de una lista de hiperparámetros y quedarse con la mejor | El conjunto de referencia: 34 combinaciones |
| Época | Una pasada completa por los datos de entrenamiento | 20 o 50 en la MLP, 10 en la CNN |
| Tasa de aprendizaje (`lr`) | Qué tan grande es cada paso de ajuste de los pesos | 0.001, 0.01 o 0.1 |
| Semilla | El número que fija el azar para que todo se repita igual | 42 en el conjunto de referencia |

## 1.8 Métricas y medición

| Término | Qué es | En nuestro proyecto |
|--------------|------------------------------------|----------------------------|
| RMSE | Raíz del error cuadrático medio: cuánto se equivoca el modelo, en las mismas unidades que lo que predice | Puntos de lidar; menor es mejor |
| R² | Qué fracción de la variación explica el modelo: 1 es perfecto, 0 es igual que predecir el promedio | Regresión lineal y MLP |
| Exactitud (*accuracy*) | Qué fracción de los ejemplos se clasificó bien | CNN |
| Matriz de confusión | Tabla de cuántos ejemplos de cada clase se clasificaron como cada clase | CNN: vehículo, peatón, otros |
| T_base | Tiempo de los 34 trabajos en secuencia, sin el sistema | 1 036.8 s |
| T_distribuido | Tiempo de los mismos 34 trabajos por el sistema, contando el arranque | Con 1, 2 y 4 nodos |
| Reducción | Cuánto menos tarda el sistema: (T_base − T_distribuido) / T_base × 100 | 35.2 % con 4 nodos |
| Aceleración (*speedup*) | Cuántas veces más rápido: T_base / T_distribuido | 1.54× con 4 nodos |
| Eficiencia | Aceleración dividida entre el número de nodos; 1 sería perfecto | 0.39 con 4 nodos |
| Ley de Amdahl | La aceleración máxima depende de qué parte del trabajo se puede hacer en paralelo | Sección 9.3 |

# 2. El sistema a grandes rasgos

Así funciona el sistema completo, de principio a fin, cuando corre en las tres computadoras:

1. **Preparación, una sola vez.** En la Mac se convierte nuScenes mini en dos archivos: `objetos.csv` (una fila por objeto) y `recortes.npy` (la imagen de cada objeto), ya partidos por escena. El **servicio de datos** los carga en la **base de datos central**.
2. **Arranque.** En la Mac corren el **coordinador**, el servicio de datos, el **dashboard** y algunos **workers**. En las laptops de Axel y Jazmin corren solo workers, configurados con la IP de la Mac. Al arrancar, cada worker descarga los datos de la base central (si no los tiene ya), avisa en qué computadora corre y se registra con el coordinador.
3. **Envío.** El usuario manda un lote, por ejemplo los 34 trabajos de referencia. El coordinador calcula el `job_id` de cada uno y los guarda en su cola.
4. **Reparto.** Cada worker le pide trabajo al coordinador cuando tiene un lugar libre. El coordinador le da uno que le quepa y anota en su base quién lo tiene.
5. **Entrenamiento.** El worker entrena en un proceso aparte, con un plazo. En cada época guarda un checkpoint (en su disco y en la base central) y reporta su avance.
6. **Resultado.** Al terminar, el worker guarda métricas y modelo en su disco y en la base central, y le avisa al coordinador. El coordinador acepta el primer resultado de cada trabajo y descarta cualquier repetido. Al cerrar cada grid search elige el mejor.
7. **Vigilancia.** Todo el tiempo, los workers mandan heartbeat. Si una computadora se apaga, el coordinador lo nota en unos 6 segundos y devuelve sus trabajos a la cola. Otro worker, aunque esté en otra computadora, los toma y continúa desde el último checkpoint guardado en la base.
8. **Visualización.** El dashboard muestra en vivo los nodos de cada computadora, la línea de tiempo de cada nodo, la cola, el avance y el contenido de la base de datos.

Con esto cumplimos los requisitos principales del proyecto: todo corre en contenedores y se comunica por gRPC; el sistema tolera la caída o la lentitud de un nodo y la caída del coordinador; repetir o reasignar un trabajo nunca duplica su resultado; termina más rápido que sin distribuir (35.2 % con 4 nodos); y las métricas coinciden exactamente con la ejecución de referencia.

# 3. Arquitectura general del sistema

## 3.1 Componentes

![Componentes del sistema repartidos en las tres computadoras. Las líneas punteadas viajan por la red wifi hasta la Mac](img/arquitectura.png)

| Componente | Contenedor | Qué hace |
|--------------|------------------------------------------|------------------------------------------|
| **Coordinador** | `coordinator` (puerto 50051), en la Mac | Recibe peticiones, genera los trabajos del grid search, guarda la cola en su base SQLite, asigna trabajos, detecta nodos caídos y plazos vencidos, reasigna y publica eventos |
| **Servicio de datos** | `datos` (puerto 50052), en la Mac | Es la base de datos central. Guarda los datos de nuScenes, los checkpoints y los resultados, y los sirve por gRPC a los nodos de cualquier computadora |
| **Worker (nodo)** | `worker`, en las tres computadoras, escalable con `--scale worker=N` | Descarga los datos de la base central, se registra, manda heartbeat, pide trabajo cuando tiene espacio, corre el pipeline en un proceso aparte, guarda checkpoints y publica el resultado |
| **Dashboard** | `dashboard` (puerto 8000), en la Mac | Se suscribe a los eventos del coordinador, consulta la base central y lo muestra todo en el navegador sin recargar la página |
| **Herramientas** | `herramientas`, `baseline`, `limpiar`, `preparar` (solo con `docker compose run`) | Enviar lotes, consultar la base, medir la línea base, limpiar resultados y preparar los datos |

## 3.2 Middleware: gRPC

Un **middleware** es la capa de software que queda entre nuestro programa y la red. Sin middleware, para que un worker le pida trabajo al coordinador tendríamos que abrir un socket, decidir cómo convertir los datos a bytes, mandarlos, esperar la respuesta, reconstruir los datos del otro lado y manejar cada error de red. Con un middleware, el worker solo escribe `stub.RequestJob(peticion, timeout=5)`, como si llamara una función local, y el middleware se encarga de todo lo demás.

Nuestro middleware es **gRPC**, un middleware de llamadas a procedimiento remoto (RPC). Funciona así:

1. **Contrato.** Escribimos en un archivo `.proto` qué funciones hay y qué mensajes reciben y devuelven. Tenemos dos: `proto/pipeline.proto` (servicio `Coordinator`) y `proto/datos.proto` (servicio `Datos`).
2. **Generación de código.** Al construir cada imagen, `grpcio-tools` genera a partir del contrato el código del cliente (*stub*) y del servidor. Ninguno de los tres escribió a mano la parte de red.
3. **Serialización.** Los mensajes viajan en **Protocol Buffers**, un formato binario más compacto que JSON. Un checkpoint o una imagen viajan como `bytes` sin convertirse a texto.
4. **Transporte.** Todo viaja sobre **HTTP/2**, que permite varias llamadas simultáneas por una sola conexión y llamadas de tipo *streaming*.
5. **Errores y plazos.** Cada llamada lleva un plazo (`timeout`). Si se vence o el servidor no responde, gRPC devuelve un código (`UNAVAILABLE`, `DEADLINE_EXCEEDED`) y nuestro código decide si reintentar.

Lo elegimos porque el enunciado lo pide, porque el contrato obliga a que los tres respetemos los mismos mensajes y porque tiene *streaming*: el coordinador manda eventos al dashboard conforme ocurren y el servicio de datos manda los archivos grandes en trozos. Como gRPC solo necesita una IP y un puerto, el mismo código funciona igual entre contenedores de una computadora y entre las tres computadoras: solo cambia la dirección (`coordinator:50051` dentro de la Mac, `192.168.x.x:50051` desde las laptops).

El servicio `Coordinator` tiene ocho funciones:

| Función | Quién la llama | Tipo | Para qué |
|----------------|-------------------|-------------|------------------------------------------|
| `SubmitJob` | usuario / scripts | unaria | Encolar un trabajo o un grid search; devuelve los `job_id` |
| `GetStatus` | usuario / dashboard | unaria | Estado y métricas de los trabajos |
| `StreamEvents` | dashboard | *streaming* del servidor | Flujo de eventos en tiempo real |
| `RegisterNode` | worker | unaria | Darse de alta con sus *slots* (lugares libres por modelo) |
| `Heartbeat` | worker | unaria | "Sigo vivo"; incluye qué trabajos corre y si está listo |
| `RequestJob` | worker | unaria | Pedir un trabajo indicando sus `free_slots` |
| `ReportProgress` | worker | unaria | Época, total de épocas y pérdida |
| `ReportResult` | worker | unaria | Resultado final (o error) de un trabajo |

El servicio `Datos` (sección 6) tiene otras ocho: `Salud`, `DescargarArchivo` (*streaming*, en trozos de 1 MB), `RegistrarNodo`, `GuardarCheckpoint`, `ObtenerCheckpoint`, `GuardarResultado`, `ListarResultados` y `Resumen`.

## 3.3 Tipos de comunicación

No todas las comunicaciones del sistema son iguales. La tabla resume cada una con la clasificación que vimos en clase:

| Comunicación | Síncrona o asíncrona | Persistente o transitoria | Patrón | Cómo compensamos lo que le falta |
|----------------------|------------------|------------------|----------|--------------------------|
| Worker → coordinador (`RequestJob`, `Heartbeat`, `ReportResult`) | Síncrona: espera la respuesta, con plazo de 5 s | Transitoria: si el coordinador no está, la llamada falla | Petición-respuesta, *pull* | Reintentos con backoff y jitter; los resultados pendientes se guardan en un *outbox* y se reenvían cuando el coordinador regresa |
| Coordinador → dashboard (`StreamEvents`) | Asíncrona: el coordinador publica y no espera a nadie | Transitoria: si el dashboard no está, el evento se pierde | Publicar-suscribir, *push* | Cola acotada por suscriptor; el dashboard pide `GetStatus` cada 5 s para corregir lo que se haya perdido |
| Worker → servicio de datos (descarga, checkpoints, resultados) | Síncrona, con reintentos | **Persistente**: lo que se guarda queda en la base aunque el nodo se apague | Petición-respuesta; descarga en *streaming* | Si la base no responde, el entrenamiento sigue con la copia local y solo se registra una advertencia |
| Worker → proceso hijo del pipeline | Asíncrona: el worker vigila al hijo sin bloquearse | Local, en la misma computadora | Proceso aparte con plazo | Si el hijo se pasa del plazo se termina; el checkpoint se conserva |
| Dashboard → navegador | Asíncrona | Transitoria | *Push* con Server-Sent Events | Al reconectarse, el navegador recibe una foto completa del estado |
| Comunicación dentro del coordinador (nodos que piden al mismo tiempo) | — | Persistente en SQLite | Cola compartida con transacciones | Un candado evita que dos nodos reciban el mismo trabajo |

La decisión más importante fue que los nodos **piden** trabajo (*pull*) en vez de que el coordinador se los **mande** (*push*). Así el coordinador nunca necesita conectarse a las laptops (solo las laptops se conectan a la Mac, lo que evita problemas de firewall), un nodo nunca recibe más trabajo del que cabe en sus *slots* y un nodo más rápido simplemente pide más seguido.

## 3.4 Volúmenes

| Ruta en el contenedor | Origen | Para qué |
|---------------------|------------------------------|------------------------------------------|
| `/data` (worker) | `./data` de cada computadora | `objetos.csv` y `recortes.npy`. En la Mac se preparan una vez; en las laptops el worker los descarga de la base central al arrancar. Durante el entrenamiento se leen del disco local: nada viaja por la red mientras se entrena |
| `/checkpoints` | `./checkpoints` de cada computadora | `/checkpoints/<job_id>/checkpoint.pt`. Cada época también se sube a la base central, para que un nodo de otra computadora pueda continuar |
| `/results` | `./results` de cada computadora | `/results/<job_id>/metrics.json` y el modelo. Una copia también va a la base central |
| `/state` | volumen con nombre `coord_state` (Mac) | La base SQLite del coordinador (`/state/coordinador.db`) |
| `/bd` | volumen con nombre `bd_datos` (Mac) | La base de datos central (`/bd/datos.db`) |

Para las dos bases usamos **volúmenes con nombre** y no carpetas del equipo porque SQLite necesita bloqueos de archivo confiables, y en las carpetas compartidas de Docker Desktop no están garantizados. Por eso las bases no aparecen como archivos dentro de la carpeta del proyecto: viven dentro de Docker, en la Mac. La sección 6.4 explica cómo verlas y cómo sacar una copia.

## 3.5 Flujo completo de un trabajo

![Flujo de un trabajo, incluyendo la caída de un nodo y la reanudación desde el checkpoint](img/secuencia.png)

Los pasos son los de la sección 2 (envío, reparto, entrenamiento y resultado). Lo importante es el orden: el coordinador marca un trabajo como `corriendo` **en disco antes** de responderle al nodo, y el nodo publica su resultado con un renombrado atómico **antes** de avisar con `ReportResult`. Así, si algo se cae entre los dos pasos, al reiniciar nada queda a medias.

## 3.6 Estados de un trabajo

![Estados de un trabajo](img/estados.png)

| Estado | Significado |
|------------|------------------------------------------|
| `pendiente` | En la cola, esperando un nodo |
| `corriendo` | Asignado a un nodo (`node_id`), con `attempts` intentos hasta ahora |
| `terminado` | Tiene su resultado único; ya no cambia |
| `fallido` | Error de configuración o agotó `MAX_ATTEMPTS = 3` intentos |
| *reasignado* | No es un estado aparte: es el contador `reassigned` y el evento `reasignado`. El trabajo regresa a `pendiente` y otro nodo lo toma. El dashboard cuenta como "reasignados" los trabajos con `reassigned > 0` |

## 3.7 Organización interna del coordinador

Al principio teníamos toda la lógica dentro de las funciones gRPC. Nos encontramos con el problema de que así no se podía probar nada sin levantar servidores. Para resolverlo separamos la lógica del transporte:

| Archivo | Responsabilidad |
|-------------------------|------------------------------------------|
| `coordinator/server.py` | Solo traduce mensajes protobuf a llamadas de `nucleo.py`. También arranca el monitor y el servidor |
| `coordinator/nucleo.py` | Toda la lógica: estados, idempotencia, reasignación, reconciliación, cierre de grids |
| `coordinator/store.py` | Persistencia SQLite (modo WAL, `synchronous=FULL`). Cada cambio de estado es una transacción |
| `coordinator/cola.py` | Qué trabajo le toca a un nodo que pide (política `DESPACHO`) |
| `coordinator/monitor.py` | Hilo que cada segundo revisa nodos caídos, plazos y huérfanos, e imprime cómo va la cola |
| `coordinator/breaker.py` | Circuit breaker por nodo |
| `coordinator/eventos.py` | Bus de eventos con una cola acotada por suscriptor |
| `coordinator/settings.py` | Variables de entorno |
| `common/lotes.py` | Normalización de números, expansión del grid y lectura de lotes. La usan coordinador, línea base y scripts, para que todos calculen los mismos `job_id` |

**Política de despacho (`cola.py`).** Por defecto (`DESPACHO=lpt`) se entregan primero las CNN, luego las MLP y al final las regresiones lineales, en orden de llegada dentro de cada tipo. Es la heurística LPT (*Longest Processing Time first*): si una CNN de varios minutos empieza al final, todos los demás nodos se quedan esperándola; si empieza primero, los trabajos cortos rellenan los huecos. Con `DESPACHO=fifo` se reparten en orden de llegada puro; el experimento E5 compara ambas.

## 3.8 Eventos y dashboard

El coordinador publica un evento por cada cosa importante. El campo `type` del `.proto` es texto libre; este es el catálogo que usamos:

| Evento | Cuándo |
|------------------------------------------|------------------------------------------|
| `nodo_registrado`, `nodo_estado`, `nodo_caido` | Alta de un nodo, cambio en lo que corre o en su breaker, nodo sin heartbeat |
| `encolado`, `duplicado` | Trabajo nuevo; envío repetido de un trabajo que ya existía |
| `asignado`, `progreso`, `terminado` | Ciclo normal del trabajo |
| `reasignado`, `fallido`, `resultado_descartado` | Fallas y duplicados |
| `breaker`, `grid_terminado`, `coordinador_iniciado` | Cambio de breaker, mejor del grid, arranque tras una caída |

El dashboard (`dashboard/app.py`) tiene tres hilos: uno escucha `StreamEvents`, otro llama a `GetStatus` cada 5 s para corregir cualquier evento perdido y el tercero le pide a la base central su `Resumen` cada 5 s. Lo que va armando lo guarda en `dashboard/estado.py` y se lo empuja al navegador con **Server-Sent Events** (`/api/eventos`). Usamos el servidor HTTP de la biblioteca estándar de Python para no agregar dependencias. Al suscribirse, el coordinador primero le manda una "foto" del estado actual de cada nodo y de cada trabajo que está corriendo, y luego los eventos en vivo.

**Diseño.** Lo llamamos *Carriles* porque nuestros datos son de conducción y porque la pregunta que más nos importa durante una demo es "¿qué está haciendo cada nodo en este momento?". La pieza principal es una **línea de tiempo por nodo**: cada nodo es un carril, agrupado bajo el nombre de su computadora (Mac de Johann, Laptop de Axel, Laptop de Jazmin). Cada trabajo es un bloque con el color de su modelo (verde lineal, amarillo MLP, azul CNN) que crece mientras corre; si el nodo corre varios trabajos a la vez, su carril se divide en pistas. Un trabajo cortado termina con una marca roja y reaparece en otro carril como intento 2, y cuando un nodo deja de mandar heartbeat su carril se raya en rojo desde ese momento. Así, la caída de un nodo y la reasignación se ven de un vistazo.

Arriba están el reloj, el estado de las conexiones y la cola (un cuadro por trabajo). Abajo, lo que se entrena ahora con su curva de pérdida, lo terminado, el mejor de cada grid, el registro de eventos y el panel de la **base de datos central**.

![Dashboard durante una prueba con tres computadoras simuladas: el nodo de la laptop de Axel dejó de responder y su CNN volvió a la cola](img/dashboard.png)

La captura es de una prueba de integración con el pipeline falso: coordinador, servicio de datos y tres workers con el nombre de cada computadora. A media corrida matamos el de Axel: su carril se raya en rojo, su CNN termina con la marca roja y el contador de reasignados sube a 1.

# 4. Patrones de diseño aplicados

Aplicamos los cinco patrones obligatorios y los tres recomendados. No usamos patrones que no resolvieran un problema concreto (nada de Kafka ni balanceadores externos).

## 4.1 Tabla resumen

| Patrón | Dónde vive | Qué falla evita |
|--------------------------|------------------------------------------|------------------------------------------|
| **Coordinador con cola** | `coordinator/nucleo.py`, `store.py`, `cola.py`, `common/lotes.py` | Perder la cuenta de qué falta, qué reasignar y cuál fue el mejor; perder la cola si el coordinador se cae |
| **Health check y heartbeat** | `worker/health.py`, `worker/main.py`, `HEALTHCHECK` de `docker/node.Dockerfile`; `nucleo.py` (`latido`, `revisar`) | Seguir esperando a un nodo muerto; mandar trabajo a un nodo sin datos |
| **Timeout** | `worker/client.py` (por llamada), `worker/runner.py` (por trabajo), `coordinator/monitor.py` (red de seguridad) | Que un nodo lento retenga un trabajo para siempre; que una llamada se quede colgada |
| **Retry con backoff y jitter** | `worker/retry.py`, `worker/client.py`, `worker/main.py` (`outbox`), `scripts/cliente_comun.py`; `MAX_ATTEMPTS` en `nucleo.py` | Perder un resultado ya entrenado por una falla pasajera; que todos reintenten al mismo tiempo |
| **Idempotencia** | `common/job_id.py`, `common/lotes.py`, `worker/storage.py`, `worker/runner.py`, `nucleo.py` (`enviar`, `resultado`), semillas en los pipelines | Entrenar dos veces lo mismo, guardar dos resultados o que un nodo lento sobrescriba a otro |
| **Bulkhead** | `worker/bulkhead.py`, límites `deploy.resources` del compose, contenedor del dashboard, `coordinator/eventos.py` | Que una CNN tire al nodo; que un dashboard saturado frene el entrenamiento |
| **Consumidores competidores** | `worker/main.py` (bucle de `RequestJob`), `coordinator/cola.py` | Nodos ociosos mientras otros están saturados |
| **Circuit Breaker** | `coordinator/breaker.py`, usado en `nucleo.py` | Que un nodo vivo pero defectuoso gaste los intentos de muchos trabajos |

## 4.2 Los cinco obligatorios

### Coordinador con cola de trabajos

Es el único componente que conoce todos los trabajos. `SubmitJob` llama a `Coordinador.enviar()` (`nucleo.py`), que:

1. Valida que el modelo esté en `MODELOS_VALIDOS = ("lineal", "mlp", "cnn")`. Si no, lanza `ErrorValidacion` y `server.py` responde `INVALID_ARGUMENT`. Lo mismo si `config_json` o `grid_json` no son JSON válido, o si el grid trae una lista vacía.
2. Con `common/lotes.py` hace el producto cartesiano del grid sobre la configuración base. Por ejemplo, `{"regularizacion": ["ridge","lasso"], "alpha": [0.01, 0.1, 1, 10]}` da 8 trabajos.
3. Calcula el `job_id` de cada combinación y los inserta en una sola transacción.

Elegimos **SQLite** en vez de un archivo JSON porque con JSON hay que reescribir todo el archivo en cada cambio (cada época de cada trabajo) y es fácil corromperlo si se olvida el `fsync`. SQLite da transacciones, consultas (`WHERE state='pendiente'`) y recuperación tras una caída, y viene incluido en Python.

### Health check y heartbeat

Un nodo que se cae no avisa; la única señal es el silencio. Usamos dos señales distintas:

- **Health check para Docker:** `worker/health.py` responde `GET /health` con 200 solo si el nodo tiene sus datos en `/data` **y** ya se registró. El `HEALTHCHECK` del Dockerfile lo consulta cada 10 s; por eso `docker compose ps` dice `healthy`.
- **Heartbeat para el coordinador:** cada `HEARTBEAT_INTERVAL_S = 2` s el nodo llama a `Heartbeat` con la lista de trabajos que corre y si está listo. En `nucleo.py`, `revisar()` marca **caído** al nodo que lleva más de `2 × 3 = 6` s sin latir (`MISSED_HEARTBEATS = 3`) y devuelve sus trabajos a la cola. Un nodo con `ready=false` no recibe trabajo.

El heartbeat también sirve para **reconciliar**: si el coordinador cree que el nodo X corre el trabajo J pero X lleva dos latidos sin mencionarlo (`LATIDOS_HUERFANO = 2`), J es un *huérfano* (por ejemplo, se perdió la respuesta de `RequestJob`) y regresa a la cola.

### Timeout (plazo)

Pusimos plazos en tres niveles:

1. **Por llamada:** cada RPC del nodo lleva `timeout=` (`CALL_TIMEOUT_S = 5` s en `worker/client.py`).
2. **Por trabajo, en el nodo:** `worker/runner.py` corre el pipeline en un proceso hijo; si pasa `timeout_s`, lo termina, conserva el checkpoint y reporta un error reintentable.
3. **Por trabajo, en el coordinador:** si un trabajo lleva `timeout_s + TIMEOUT_GRACIA_S` (30 s) en `corriendo` sin resultado, `revisar()` lo reasigna aunque el nodo siga latiendo. Cubre el caso en que el reporte del nodo nunca llega.

El plazo depende del modelo porque una CNN tarda mucho más que una regresión: `TIMEOUT_LINEAL_S = 120`, `TIMEOUT_MLP_S = 900` y `TIMEOUT_CNN_S = 1800`. El coordinador lo manda en `JobAssignment.timeout_s`. Después de correr la línea base, la regla es fijarlos en unas 3 veces la duración máxima observada de cada modelo; `correr_baseline.py` imprime ese valor sugerido.

### Retry con backoff exponencial y jitter

Reintentar está bien para fallas pasajeras (el coordinador se está reiniciando, la red falló un momento), pero si diez nodos reintentan exactamente al mismo tiempo vuelven a tumbar al servidor. Por eso la espera crece (*backoff exponencial*) y tiene un componente al azar (*jitter*). En `worker/retry.py` la espera del intento *n* es un número al azar entre 0 y `min(8, 0.5 × 2^n)` segundos, con 5 intentos como máximo. Solo se reintentan los códigos pasajeros (`UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `ABORTED`); un `INVALID_ARGUMENT` no tiene caso reintentarlo.

Tres usos concretos:

- `register_forever()` en `worker/main.py` reintenta el registro mientras el coordinador no responda.
- Si `ReportResult` agota sus reintentos, el resultado (que ya está en disco) se guarda en el **`outbox`** y se reenvía en cada vuelta del bucle principal. Nunca se vuelve a entrenar para reportar.
- Los scripts usan lo mismo (`con_retry` en `scripts/cliente_comun.py`).

A nivel de trabajo, un error reintentable regresa el trabajo a la cola hasta `MAX_ATTEMPTS = 3`. Reintentar es seguro precisamente porque todo es idempotente.

### Idempotencia

Cubrimos los cinco puntos que pide el enunciado:

| Requisito | Cómo lo cumplimos |
|--------------------------|------------------------------------------|
| Identificador determinista | `compute_job_id()` hace SHA-256 del JSON canónico (llaves ordenadas) de modelo, configuración, `data_version` y semilla. El resultado se ve así: `mlp-b04afe1034070120` |
| Envío repetido | Si el `job_id` ya existe, `enviar()` no lo encola otra vez: devuelve el mismo id y emite `duplicado`. Única excepción a propósito: si estaba `fallido`, reenviarlo lo reactiva |
| Resultado único | `resultado()` acepta el **primer** éxito de un trabajo no terminado y responde `accepted=False` a cualquier otro |
| Escritura atómica | El nodo entrena en `/results/.tmp/<job_id>__<nodo>__<uuid>/` y al final hace `os.rename` a `/results/<job_id>`. Renombrar es atómico: nadie ve un resultado a medias. Si la carpeta final ya existe, otro nodo ganó y la temporal se borra (`worker/storage.py`) |
| Mismo resultado al repetir | El nodo llama a `set_seeds(seed)` y los pipelines barajan con un generador con semilla `seed × 1000 + época`, usan `num_workers=0` y el mismo número de hilos (`TORCH_THREADS=2`) |

**El detalle de `alpha=1` contra `alpha=1.0`.** Al calcular los `job_id` de la bitácora nos encontramos con que `{"alpha": 1}` y `{"alpha": 1.0}` daban ids distintos (`lineal-1089e7fed6285bdc` contra `lineal-0a0aaa2f1b7fb711`). El JSON canónico escribe `1` y `1.0` diferente, así que el mismo trabajo mandado desde dos clientes podía correr dos veces. Como acordamos no tocar `common/job_id.py`, lo resolvimos en `common/lotes.py`: `normalizar_numeros()` convierte cualquier número decimal con valor entero en entero (recursivamente, también dentro de listas) **antes** de calcular el id. La prueba `test_uno_y_uno_punto_cero_dan_el_mismo_job_id` lo comprueba.

## 4.3 Los tres recomendados

### Bulkhead

El nombre viene de los compartimentos de un barco: si uno se inunda, los demás siguen secos. Tenemos tres compartimentos:

1. **Dentro del nodo** (`worker/bulkhead.py`): hasta 4 lineales, 2 MLP y 1 CNN a la vez, con máximo 4 en total (`SLOTS_LINEAL`, `SLOTS_MLP`, `SLOTS_CNN`, `MAX_CONCURRENT`). El nodo le dice al coordinador cuánto le cabe en `free_slots` y `cola.py` solo le da trabajos que quepan.
2. **Por contenedor**: `cpus: "2.0"` y `memory: 3g` por worker. Si una CNN se pasa de memoria, muere ese contenedor y no la máquina. Además cada trabajo corre en su propio proceso, así que un error en el entrenamiento no tumba al worker.
3. **Dashboard aislado**: contenedor propio con `cpus: "0.5"` y `memory: 256m`, máximo `MAX_CLIENTES = 20` navegadores. En el coordinador cada suscriptor de `StreamEvents` tiene una cola de máximo `MAX_COLA_SUSCRIPTOR = 1000` eventos; si se llena, se corta a ese suscriptor en vez de bloquear al coordinador (prueba `test_suscriptor_lento_se_corta_sin_bloquear`).

### Consumidores competidores

Los nodos **piden** trabajo (`RequestJob`) cuando tienen un lugar libre; el coordinador nunca empuja. Con trabajos de duración tan distinta (segundos contra minutos), repartir en turnos dejaría nodos ociosos. Así, el nodo que termina rápido pide más seguido y el reparto se equilibra solo. Agregar nodos es solo `--scale worker=N`, y si un nodo cae simplemente deja de pedir.

### Circuit Breaker

Es como el interruptor de la luz de una casa: si algo falla repetidamente, se "bota" un rato para no seguir haciendo daño. En `coordinator/breaker.py`, cada nodo tiene uno:

- **Cerrado** (normal). Con `BREAKER_FALLAS = 3` fallos seguidos pasa a **abierto**.
- **Abierto**: `RequestJob` de ese nodo responde que no hay trabajo durante `BREAKER_ESPERA_S = 60` s. El nodo sigue latiendo: no está caído, solo castigado.
- **Medio abierto**: se le da **un** trabajo de prueba. Si sale bien, se cierra; si falla, se abre otra vez.

Cuentan como fallo los errores reintentables y los plazos vencidos. Un error de configuración no cuenta, porque es culpa del trabajo y no del nodo. Sin breaker, un nodo estrangulado tomaría trabajo tras trabajo y les quemaría los intentos a todos.

# 5. Tolerancia a fallos e idempotencia

Para cada falla explicamos qué pasa en el código, paso a paso. Todos estos casos tienen prueba en `tests/test_coordinador.py`, y los cuatro escenarios de la demostración los ensayamos con el coordinador y los workers reales usando el pipeline falso.

## 5.1 ¿Qué pasa en el código si se cae un worker a media ejecución?

Supongamos que `worker-1` va en la época 6 de una CNN y lo detenemos con `docker stop`.

1. `worker-1` ya había guardado `/checkpoints/<job_id>/checkpoint.pt` al terminar la época 6, y también lo había subido a la base central. `save_checkpoint()` escribe a un archivo temporal y luego hace `os.replace`, así que el checkpoint nunca queda a medias.
2. `worker-1` deja de llamar a `Heartbeat`.
3. Cada segundo, `monitor.py` llama a `Coordinador.revisar()`. Cuando `ahora − last_seen > 6 s`, marca el nodo como caído, emite `nodo_caido` y, en la misma transacción, pasa sus trabajos de `corriendo` a `pendiente` con `reassigned + 1` (`_reencolar`).
4. El siguiente nodo con un lugar libre para CNN llama a `RequestJob` y recibe el **mismo `job_id`** con `attempt=2`.
5. En ese nodo, `cnn.py` primero trae de la base central el checkpoint si es más nuevo que el que tiene (así funciona aunque el nodo esté en otra computadora), luego llama a `load_checkpoint()`, restaura la red, el optimizador y el generador aleatorio, imprime `reanudando desde la época 6` y sigue con la 7. Se pierde como máximo una época.
6. Al terminar publica `/results/<job_id>` y reporta. Las métricas son las mismas que si no se hubiera interrumpido; las pruebas `test_cnn_reanudar_da_lo_mismo_que_no_interrumpir` y la equivalente para MLP lo comprueban.
7. Si `worker-1` vuelve, su siguiente heartbeat recibe `known=False`, se registra de nuevo solo y, al arrancar, borra sus carpetas temporales huérfanas (`cleanup_temp_dirs`).

En la prueba de integración con dos workers, al matar uno el coordinador escribió en su log: `nodo w1 CAÍDO (6s sin heartbeat); 3 trabajos devueltos a la cola`, y el otro worker continuó esos trabajos desde las épocas 4, 2 y 4.

## 5.2 ¿Qué pasa en el código si un nodo se vuelve lento?

El nodo sigue vivo (manda heartbeat) pero entrena muy despacio, por ejemplo porque le bajamos la CPU con `docker update --cpus 0.1`.

1. En `worker/runner.py`, el ciclo que vigila al proceso hijo compara el tiempo transcurrido contra `timeout_s`. Al pasarse, termina el proceso (`terminate`, y si no responde, `kill`), borra la carpeta temporal y **conserva el checkpoint**.
2. Reporta `success=False, retryable=True, error="timeout de 60s"`.
3. En `nucleo.py`, `resultado()` acepta el fallo porque viene del nodo asignado. Lo cuenta en el breaker del nodo y llama a `_reencolar(..., "timeout")`: el trabajo vuelve a `pendiente`.
4. Otro nodo lo toma y continúa desde el checkpoint que dejó el lento.
5. Si el nodo lento acumula 3 fallos seguidos, su breaker se abre y no recibe trabajo durante 60 s.
6. Si el reporte del nodo nunca llegara, el monitor reasigna el trabajo por su cuenta al pasar `timeout_s + 30 s` (prueba `test_monitor_detecta_plazo_vencido_aunque_el_nodo_siga_vivo`).
7. Tras `MAX_ATTEMPTS = 3` intentos el trabajo queda `fallido` con su error visible. Nunca se espera para siempre.

## 5.3 ¿Qué pasa en el código si se manda dos veces el mismo trabajo o llega un resultado duplicado?

| Situación | Qué hace el código | Resultado |
|------------------------------------------|------------------------------------------|-------------------------------|
| El usuario manda el mismo trabajo dos veces | Mismo `job_id`; `enviar()` lo encuentra en SQLite, no lo inserta y emite `duplicado` | Corre una vez |
| Se reenvía un trabajo ya terminado | Se devuelve el mismo id; `GetStatus` da sus métricas al instante | Cero cómputo |
| Se reenvía el grid con una combinación nueva | Solo la combinación nueva se encola | Grid incremental |
| `ReportResult` llega dos veces (el nodo reintentó porque se perdió el `Ack`) | El segundo encuentra el trabajo `terminado` → `accepted=False` | Un resultado en SQLite |
| Dos nodos terminan el mismo trabajo (uno era lento y fue reemplazado) | Se acepta el primer éxito (el resultado es igual por la semilla); el segundo recibe `accepted=False`. En disco, solo un `rename` gana | Una carpeta en `/results` |
| Un nodo recibe un trabajo cuyo resultado ya está en disco | `runner.py` encuentra `metrics.json` y reporta sin entrenar | Cero cómputo |
| Un nodo viejo reporta un **fallo** de un trabajo que ya corre en otro | Se ignora: solo se aceptan fallos del nodo asignado ahora | No se desasigna un trabajo sano |

En la prueba de integración, al reenviar el lote completo el script imprimió los mismos `job_id` (todos marcados `OK`), y `results/` siguió con una carpeta por trabajo y cero temporales.

## 5.4 ¿Qué pasa en el código si se cae el coordinador?

![Recuperación del coordinador tras un reinicio](img/reinicio.png)

**Qué se guarda.** Todo el estado vive en `/state/coordinador.db`: los trabajos con sus estados, intentos, métricas y progreso; los nodos conocidos; los envíos (grids) y el historial de eventos. Usamos `journal_mode=WAL` y `synchronous=FULL`, y cada cambio de estado se hace dentro de `with store.tx():`. Un detalle importante: `pedir_trabajo()` confirma la asignación en disco **antes** de responder al nodo, así que nunca hay un nodo trabajando en algo que el coordinador "olvidó" haber asignado.

**Mientras está caído:**

- Los workers **siguen entrenando**, porque el pipeline corre en su propio proceso y no necesita al coordinador.
- Los heartbeats y `RequestJob` fallan con `UNAVAILABLE` y se reintentan.
- Los resultados que terminan se quedan en el `outbox` (ya están publicados en `/results`).
- El dashboard muestra "coordinador desconectado" y reintenta con backoff.

**Al reiniciar (`docker compose start coordinator`):**

1. `restaurar()` abre la misma base. Los trabajos `pendiente`, `terminado` y `fallido` quedan exactamente igual. Emite `coordinador_iniciado` con los conteos.
2. Los trabajos que estaban `corriendo` **no** se regresan a la cola de inmediato: su nodo probablemente siga entrenando. Esperan `GRACIA_REINICIO_S = 15` s.
3. Como el coordinador recién arrancado no conoce a nadie, el siguiente heartbeat de cada nodo recibe `HeartbeatReply.known == False` y el nodo llama solo a `RegisterNode` (ya lo hacía `worker/main.py`).
4. El primer heartbeat después del registro trae `running_jobs`. Los trabajos que aparecen ahí siguen asignados a ese nodo, sin reasignarse.
5. El `outbox` reenvía los resultados pendientes; se aceptan siempre que el trabajo no esté terminado. No se re-entrena nada.
6. Al acabar la gracia, los trabajos `corriendo` cuyo nodo no regresó vuelven a `pendiente` con motivo `huerfano`.

En la prueba de integración matamos el coordinador con `kill -9` a media ejecución. Al volver imprimió `estado restaurado: {'pendiente': 0, 'corriendo': 1, 'terminado': 9, ...}`, el worker se re-registró solo cuatro segundos después y el trabajo que seguía corriendo terminó sin reasignarse.

**Limitación que aceptamos.** El coordinador es una sola instancia: mientras está caído no se aceptan trabajos nuevos. No lo replicamos porque recuperarse desde disco en unos segundos es suficiente para el alcance del proyecto y mucho más fácil de demostrar. Además, `restart: unless-stopped` lo vuelve a levantar si el proceso muere solo.

## 5.5 Otras fallas que consideramos

| Falla | Qué pasa |
|------------------------------------------|------------------------------------------|
| Configuración inválida (llave mal escrita, `regularizacion: "svm"`) | El pipeline lanza `ValueError` → el nodo lo marca no reintentable → `fallido` sin gastar intentos ni penalizar al nodo |
| Faltan `objetos.csv` o `recortes.npy` | `/health` responde 503, el nodo manda `ready=false` y no recibe trabajos |
| La red diverge (`lr=0.1`) y la pérdida es `NaN` | Las métricas se guardan como `null` (`finito()` en `pipelines/datos.py`, `limpiar()` en `eventos.py`) para que el JSON siga siendo válido |
| Se pierde la respuesta de `RequestJob` | Reconciliación por heartbeat: el trabajo se declara huérfano tras dos latidos |

# 6. Las bases de datos

El sistema tiene **dos bases de datos**, las dos en SQLite y las dos en la Mac de Johann. No aparecen como archivos dentro de la carpeta del proyecto porque viven en volúmenes de Docker: se crean solas la primera vez que se levanta el sistema y se pueden consultar con los comandos de la sección 6.4.

## 6.1 Qué guarda cada una

| | Base del coordinador | Base de datos central |
|------------------|------------------------------------------|------------------------------------------|
| Archivo | `/state/coordinador.db`, volumen `coord_state` | `/bd/datos.db`, volumen `bd_datos` |
| Código | `coordinator/store.py` (Fase 1, Axel) | `servicio_datos/bd.py` (entre los tres) |
| Quién la usa | Solo el coordinador, directamente | Todos los nodos y el dashboard, por gRPC (puerto 50052) |
| Para qué | Saber en qué va cada trabajo y recuperarse si el coordinador se cae | Que todas las computadoras tengan los mismos datos y que un trabajo pueda continuar en otra computadora |
| Tablas | `trabajos` (cola, estado, nodo, intentos, métricas), `nodos`, `envios` (grids y su mejor trabajo), `eventos` | `objetos`, `recortes`, `archivos`, `checkpoints`, `resultados`, `nodos`, `version` |

Las tablas de la base central:

| Tabla | Una fila por | Columnas principales |
|------------|------------------------------|------------------------------------------|
| `objetos` | objeto anotado de nuScenes | escena, split, categoría, grupo, distancia, tamaño, visibilidad, puntos de lidar y radar, velocidad |
| `recortes` | imagen de un objeto | índice, grupo, split y la imagen de 64 × 64 como BLOB |
| `archivos` | archivo que descargan los nodos | nombre, SHA-256, tamaño y contenido (`objetos.csv`, `recortes.npy`, `VERSION.json`) |
| `checkpoints` | trabajo | la última época guardada, qué nodo la guardó y el checkpoint como BLOB |
| `resultados` | trabajo terminado | métricas en JSON, nodo, y el modelo entrenado como BLOB |
| `nodos` | nodo | en qué computadora corre (`EQUIPO`) y su arquitectura |
| `version` | versión de los datos | `data_version` y la huella SHA-256 de los archivos importados |

## 6.2 ¿Por qué agregamos una base central?

Con una sola computadora, los nodos compartían las carpetas `data/`, `checkpoints/` y `results/`. Al pasar a tres computadoras eso dejó de funcionar, y nos encontramos con tres problemas:

1. **Los datos había que copiarlos a mano** (USB o Drive) a cada laptop, y si alguien volvía a correr `preparar` podía terminar con datos distintos.
2. **Los checkpoints se quedaban en la computadora donde se hicieron.** Si se caía un nodo de la laptop de Axel, la Mac tomaba su trabajo pero tenía que empezar desde la época 0.
3. **Los resultados quedaban repartidos** en tres carpetas `results/` distintas.

Lo resolvimos con un **servicio de datos**: un contenedor en la Mac que guarda todo en una base SQLite y lo ofrece por gRPC con el contrato `proto/datos.proto`. Los nodos nunca abren la base directamente (SQLite no se puede compartir por la red); siempre pasan por el servicio. Como el contrato del coordinador (`pipeline.proto`) no cambió, nada de lo que ya funcionaba se tuvo que modificar.

## 6.3 Cómo la usan los entrenamientos

Cada nodo y cada entrenamiento usan la base en cuatro momentos (`common/servicio_datos.py`):

| Momento | Qué hace | Regla que evita problemas |
|------------------|------------------------------------------|------------------------------------------|
| Al arrancar el nodo (`common/obtener_datos.py`) | Compara la huella SHA-256 de sus archivos con la de la base y descarga solo lo que falta o cambió, en trozos de 1 MB. Después registra en qué computadora corre | Se descarga a un archivo temporal, se verifica la huella y solo entonces se renombra (escritura atómica). Si la base no responde, el contenedor se reinicia y vuelve a intentar |
| Antes de entrenar | Pregunta si la base tiene un checkpoint de ese trabajo más nuevo que el suyo; si lo tiene, lo descarga y continúa desde ahí | Solo se usa si la época es mayor que la del checkpoint local |
| Al final de cada época | Sube el checkpoint a la base | La base solo acepta una época **mayor** que la que ya tiene: un nodo lento que va atrasado no puede pisar el avance de otro |
| Al terminar | Guarda métricas y modelo | `INSERT OR IGNORE` con el `job_id` como llave: el primer resultado se queda y los repetidos se descartan (idempotencia) |

Si el servicio de datos se cae durante una corrida, los entrenamientos **no se detienen**: siguen con su copia local y solo registran una advertencia. Lo único que se pierde mientras tanto es poder continuar un trabajo en otra computadora.

**Lo comprobamos** con una prueba contra el servicio real. Un "nodo A" guardó las épocas 1, 2 y 3 de un trabajo y se detuvo. Un "nodo B", con su carpeta de checkpoints vacía (como si estuviera en otra computadora), pidió el trabajo y cargó la época 3 traída de la base. Después, el nodo A intentó subir otra vez la época 2 y la base la rechazó, y cuando los dos intentaron guardar un resultado, solo se aceptó el primero. En la integración con tres workers, el que arrancó sin datos descargó los tres archivos y los otros dos registraron que ya los tenían al día.

## 6.4 Cómo ver la base

Todos los comandos se corren **en la Mac**, con el sistema levantado.

**1. Resumen.** Muestra cuántas filas tiene cada tabla, qué nodos de qué computadora se registraron y, con `--resultados`, los resultados guardados:

```bash
docker compose run --rm herramientas python scripts/ver_bd.py --resultados
```

**2. Consultas SQL.** `servicio_datos/sql.py` corre dentro del contenedor `datos`, que tiene montadas las dos bases. Abre la base en modo solo lectura, así que no se puede borrar nada por accidente:

```bash
# Tablas de la base central y de la del coordinador
docker compose exec datos python servicio_datos/sql.py --tablas
docker compose exec datos python servicio_datos/sql.py --bd coordinador --tablas

# Los datos de nuScenes: cuántos objetos y cuántos puntos de lidar en promedio, por grupo
docker compose exec datos python servicio_datos/sql.py "SELECT grupo, split, COUNT(*) AS objetos, ROUND(AVG(puntos_lidar),1) AS lidar FROM objetos GROUP BY grupo, split"

# Qué checkpoint hay de cada trabajo y quién lo guardó
docker compose exec datos python servicio_datos/sql.py "SELECT job_id, epoca, nodo FROM checkpoints"

# Qué nodo corre en qué computadora
docker compose exec datos python servicio_datos/sql.py "SELECT equipo, COUNT(*) AS nodos FROM nodos GROUP BY equipo"

# La cola del coordinador: cuántos trabajos hay en cada estado y cuántas reasignaciones
docker compose exec datos python servicio_datos/sql.py --bd coordinador "SELECT state, COUNT(*) AS trabajos, SUM(reassigned) AS reasignados FROM trabajos GROUP BY state"
```

**3. En el dashboard.** El panel "Base de datos central" muestra los mismos conteos y se actualiza cada 5 s.

**4. Sacar una copia para abrirla con otro programa** (por ejemplo, DB Browser for SQLite). `--copia` usa la función de respaldo de SQLite, que da una copia consistente aunque la base se esté escribiendo en ese momento:

```bash
docker compose exec datos python servicio_datos/sql.py --copia /tmp/datos.db
docker compose cp datos:/tmp/datos.db ./datos.db
docker compose exec datos python servicio_datos/sql.py --bd coordinador --copia /tmp/coordinador.db
docker compose cp datos:/tmp/coordinador.db ./coordinador.db
```

**Cuidado:** `docker compose down -v` borra los dos volúmenes, es decir, las dos bases. Para apagar sin perderlas se usa `docker compose down`, sin `-v`. Si se borra la base central, el servicio vuelve a importar `objetos.csv` y `recortes.npy` desde `data/` en el siguiente arranque, pero los checkpoints y resultados guardados se pierden (los de `results/` en cada computadora siguen ahí).

# 7. Datos y modelos sobre nuScenes

## 7.1 Preparación de los datos

Leer nuScenes con su biblioteca en cada trabajo sería lentísimo, así que lo preparamos **una sola vez** con `scripts/preparar_datos.py` (en el contenedor `preparar`, que usa `nuscenes-devkit==1.1.11`). El script genera tres archivos en `data/`:

**`objetos.csv`**: una fila por objeto anotado. Descartamos los objetos que ningún sensor vio (0 puntos de lidar y de radar).

| Columna | De dónde sale |
|--------------------------|------------------------------------------|
| `id`, `escena`, `split` | Token de la anotación, nombre de la escena, partición asignada |
| `categoria`, `grupo` | Categoría de nuScenes y su grupo: `vehicle.*` → vehiculo, `human.pedestrian.*` → peaton, lo demás → otros |
| `distancia` | Distancia en el plano entre el centro de la caja y el vehículo |
| `ancho`, `largo`, `alto` | Tamaño de la caja 3D |
| `visibilidad` | 1 a 4 (de 0–40 % a 80–100 % visible) |
| `puntos_lidar`, `puntos_radar` | Puntos dentro de la caja. `puntos_lidar` es la variable a predecir |
| `velocidad` | Rapidez del objeto (objetivo alternativo) |
| `idx_recorte` | Posición en `recortes.npy` (−1 si no hay recorte) |

**`recortes.npy`**: un arreglo de NumPy con un registro por recorte: la imagen (`img`, 64 × 64 × 3, `uint8`), el `grupo`, el `split` y el `id`. Para cada objeto buscamos, entre las 6 cámaras, la que lo ve con mayor área; proyectamos las 8 esquinas de su caja 3D, tomamos el rectángulo que las encierra, lo hacemos cuadrado y lo reducimos a 64 × 64. Descartamos recortes de menos de 16 píxeles de lado. Guardamos en `uint8` porque ocupa cuatro veces menos que `float32`; la normalización se hace en cada lote durante el entrenamiento.

**`VERSION.json`**: la `data_version`, los conteos por split y grupo, y el SHA-256 de los dos archivos, para comprobar que todos los nodos tienen exactamente los mismos datos.

Si todavía no tenemos nuScenes montado, `--sintetico` genera datos falsos con la misma estructura y las mismas reglas: figuras simples según el grupo, y puntos de lidar que caen con el cuadrado de la distancia. Esos datos se marcan con `data_version = sintetico-v1` y **no sirven para el reporte**, pero nos permitieron probar todo el sistema de punta a punta.

## 7.2 ¿Por qué partimos por escena y no al azar?

Una escena de nuScenes son unos 20 segundos de grabación, y dos cuadros seguidos son casi la misma foto. Si repartiéramos los objetos al azar, el mismo coche aparecería en entrenamiento y en prueba con medio segundo de diferencia: el modelo "se sabría las respuestas" y las métricas saldrían infladas. Por eso **una escena completa va a un solo split**. La asignación es una constante fija en el script (`SPLIT_ESCENAS`), sin azar:

| Split | Escenas | Criterio |
|---------|------------------------------------------|-------------------------|
| `train` | scene-0061, scene-0553, scene-0757, scene-0796, scene-1077, scene-1100 | 6 escenas |
| `val` | scene-0103, scene-0916 | Las 2 de `mini_val` oficial |
| `test` | scene-0655, scene-1094 | 2 escenas fijas |

Con nuScenes mini quedaron 15 072 objetos en `objetos.csv` y 14 676 recortes en `recortes.npy`:

| Split | vehículo | peatón | otros |
|---------|----------|---------|---------|
| train | 3 150 | 2 028 | 2 501 |
| val | 2 496 | 1 260 | 100 |
| test | 2 279 | 1 065 | 193 |

Se nota que la partición por escena no deja los grupos balanceados: en validación solo hay 100 objetos "otros". No lo corregimos a mano porque mover objetos entre splits rompería justamente la regla de no mezclar escenas.

El script imprime esta tabla, y **se detiene con error** si una escena aparece en dos splits o si algún grupo falta en algún split. Usamos `train` para entrenar, `val` para elegir el mejor de cada grid y reportamos `test`.

## 7.3 Los tres pipelines

Los tres cumplen la misma firma, `run(config, data_dir, out_dir, seed, checkpoint_dir, report_progress) -> dict`. Cargan los datos con `pipelines/datos.py` (así usan la misma partición), rechazan llaves desconocidas en la configuración con `ValueError` y no escriben `metrics.json`: eso lo hace el nodo de forma atómica.

**Entradas para lineal y MLP:** distancia, ancho, largo, alto, visibilidad y el grupo en *one-hot* (una columna 0/1 por grupo). No usamos `puntos_radar` como entrada porque mide casi lo mismo que la variable objetivo.

| | `lineal.py` | `mlp.py` | `cnn.py` |
|-----------------|------------------------------------------|------------------------------------------|------------------------------------------|
| Biblioteca | scikit-learn | PyTorch (CPU) | PyTorch (CPU) |
| Tarea | Predecir `puntos_lidar` | La misma, para comparar | Clasificar el recorte en vehículo, peatón u otros |
| Hiperparámetros | `regularizacion` (ninguna, ridge, lasso), `alpha`, `normalizar`, `objetivo` | `capas`, `lr`, `epochs`, `batch_size`, `normalizar`, `objetivo` | `filtros`, `capas_conv`, `lr`, `img` (32 o 64), `epochs`, `batch_size`, `aumentar`, `pesos_clase` |
| Métricas | `rmse`, `r2` (prueba) y `rmse_val`, `r2_val` | Las mismas | `accuracy`, `accuracy_val`, `confusion_matrix`, `exactitud_por_clase` |
| Checkpoint | No hace falta (tarda segundos) | Cada época | Cada época |
| Modelo guardado | `model.joblib` | `model.pt` | `model.pt` |

Detalles que nos costó resolver:

- **MLP:** los puntos de lidar llegan a miles, así que la pérdida sin escalar era enorme y el entrenamiento inestable. Por eso la salida se estandariza internamente y las métricas se calculan en la escala original.
- **CNN:** cada bloque es convolución 3 × 3 → ReLU → MaxPool, y el número de filtros se duplica en cada bloque. Al final, un promedio global y una capa lineal de 3 salidas. Con `img=32`, `datos.py` reduce los recortes promediando bloques de 2 × 2, por partes de 1024 imágenes para no crear un arreglo temporal enorme dentro del límite de 3 GB del nodo.
- **Checkpoint y reproducibilidad:** en cada época se guardan modelo, optimizador, época y estado del generador aleatorio de PyTorch. Como el barajado de la época *e* usa un generador con semilla `seed × 1000 + e`, reanudar da **exactamente** las mismas métricas que no interrumpir. Los `DataLoader` usan `num_workers=0`.
- **Objetivo en logaritmo:** con `objetivo = "log_puntos_lidar"` se predice log(1 + puntos) y se reporta además `rmse_original` en la escala normal, para poder comparar.

# 8. Guía práctica de ejecución y demostración

## 8.1 Requisitos

- Docker Desktop (Windows/macOS) o Docker Engine con Compose v2 (Linux).
- Para 4 nodos: **8 CPU lógicas y unos 14 GB de RAM** asignados a Docker (4 × 2 CPU / 3 GB, más coordinador y dashboard). Con menos funciona, pero los nodos compiten por CPU y la reducción de tiempo baja.
- nuScenes v1.0-mini descomprimido (debe tener `v1.0-mini/` y `samples/`).
- Python 3.10 o más reciente en el equipo, **solo** para `scripts/medir.py` (no necesita paquetes).

Los comandos están en PowerShell; en Linux/macOS son iguales.

## 8.2 Levantar desde cero

```powershell
# 1. Indicar dónde está nuScenes mini
Set-Content .env "NUSCENES_DIR=C:/datos/nuscenes-mini"

# 2. Construir las imágenes (la primera vez tarda: descarga PyTorch)
docker compose build

# 3. Preparar los datos UNA vez  (sin nuScenes: agregar --sintetico)
docker compose --profile datos run --rm preparar

# 4. Levantar coordinador + base de datos + N nodos + dashboard
docker compose up -d --scale worker=4      # o worker=2, o worker=1
docker compose ps                          # los worker deben decir "healthy"

# 5. Encolar los 34 trabajos de referencia y esperar
docker compose run --rm herramientas python scripts/enviar_referencia.py --esperar
```

El dashboard queda en <http://localhost:8000>. Los resultados quedan en `results/<job_id>/`. Para ver el estado en cualquier momento: `docker compose run --rm herramientas python scripts/enviar_referencia.py --estado`, o `docker compose logs -f coordinator`, que cada 5 s imprime cuántos trabajos hay en cada estado.

Para dejar todo limpio (también borra las dos bases de datos, sección 6.4):

```powershell
docker compose down -v
docker compose run --rm limpiar
```

Las pruebas automáticas corren con `docker compose run --rm herramientas python -m unittest discover -s tests -v` (63 pruebas: 14 del nodo, 24 del coordinador, 12 de pipelines y datos, 5 del dashboard y 8 de la base central).

## 8.3 Guion de la demostración en vivo

**Preparación:** sistema limpio, `docker compose up -d --scale worker=4`, el dashboard abierto y una terminal con `docker compose logs -f coordinator`.

**Demo 1 — Caída de un nodo**

1. Encolar la referencia: `docker compose run --rm herramientas python scripts/enviar_referencia.py --esperar`.
2. En el dashboard, esperar a que un nodo corra una CNN en la época 3 o más. Copiar su nombre: el `node_id` es el id corto del contenedor.
3. En otra terminal: `docker stop <node_id>`.
4. Qué mostrar: en unos 6 s el log dice `nodo <id> CAÍDO`, el dashboard lo pinta de rojo, sube el contador de reasignados y el trabajo aparece en otro nodo con intento 2. En el log de ese nodo se lee `reanudando desde la época N`.
5. Al final, 34 terminados y exactamente 34 carpetas de resultado:
   `(Get-ChildItem results -Directory | Where-Object Name -ne ".tmp").Count`.

**Demo 2 — Envío repetido**

1. `docker compose run --rm herramientas python scripts/enviar_trabajo.py --veces 2`: imprime el mismo `job_id` en los dos envíos y el trabajo corre una sola vez (`intentos: 1`).
2. Para que se note más, reenviar toda la referencia ya terminada: responde al instante con los mismos 34 ids, el dashboard registra los `duplicado` y no se entrena nada nuevo.

**Demo 3 — Nodo lento**

1. Levantar con un plazo corto de CNN y 2 nodos:
   `docker compose down -v; docker compose run --rm limpiar; $env:TIMEOUT_CNN_S = "60"; docker compose up -d --scale worker=2`.
2. Estrangular un nodo: `docker update --cpus 0.1 <node_id>`.
3. Mandar dos CNN cortas: `docker compose run --rm herramientas python scripts/enviar_referencia.py --lote experimentos/demo_lento.json --esperar`.
4. Qué mostrar: a los 60 s el nodo lento corta su proceso (`se venció el plazo de 60s`), el trabajo vuelve a la cola con motivo *se venció el plazo* y el nodo sano lo termina desde el checkpoint. Si el lento acumula 3 fallos, el dashboard muestra su breaker abierto.
5. Restaurar: `docker update --cpus 2 <node_id>` y `Remove-Item Env:TIMEOUT_CNN_S`.

**Demo 4 — Caída del coordinador**

1. Con la referencia corriendo: `docker compose kill coordinator`.
2. Mostrar que los workers siguen entrenando (`docker compose logs -f worker`) y que el dashboard dice "coordinador desconectado".
3. Unos 20 s después: `docker compose start coordinator`.
4. Qué mostrar: el log imprime `estado restaurado` con los conteos; cada worker se re-registra solo y reenvía sus resultados pendientes; los trabajos que seguían corriendo no se reasignan, y al final cada trabajo tiene un solo resultado.

## 8.4 Corrida con las tres computadoras

La Mac de Johann es la **máquina principal**: corre el coordinador, el servicio de datos con la base central, el dashboard y dos workers. Las laptops de Axel y Jazmin corren solo workers. Todo lo que se guarda (cola, datos, checkpoints, resultados) queda en la Mac.

| Computadora | Qué corre | Puertos que usa |
|------------------|------------------------------------------|------------------------------------------|
| Mac de Johann | `coordinator`, `datos`, `dashboard`, `worker` × 2 | Recibe conexiones en 50051 (coordinador), 50052 (base) y 8000 (dashboard) |
| Laptop de Axel | `worker` × 2 | Solo se conecta a la Mac |
| Laptop de Jazmin | `worker` × 2 | Solo se conecta a la Mac |

**Antes del día de la prueba (cada quien en su computadora)**

1. Instalar Docker Desktop y descomprimir el mismo zip del proyecto.
2. Construir la imagen del nodo, porque descarga PyTorch y tarda: `docker compose build worker`. En la Mac, `docker compose build` construye todas.
3. Solo en la Mac: preparar los datos con `docker compose --profile datos run --rm preparar`. Las laptops **no** necesitan nuScenes ni la carpeta `data/`: la descargan de la base central.

**Paso 1. Misma red.** Las tres computadoras se conectan a la misma red wifi. Si la red de la escuela no deja que los equipos se vean entre sí (pasa en muchas redes públicas), usar el hotspot de un celular.

**Paso 2. Levantar la Mac.**

```bash
ipconfig getifaddr en0                     # IP de la Mac, por ejemplo 192.168.1.50
docker compose down                        # sin -v, para no borrar las bases
docker compose run --rm limpiar            # opcional: empezar sin resultados viejos
docker compose up -d --scale worker=2
docker compose ps                          # coordinator, datos, dashboard y worker en "healthy"
```

Si macOS pregunta si Docker puede aceptar conexiones entrantes, responder que sí. Si el firewall está activado, revisar en Configuración del Sistema → Red → Firewall → Opciones que Docker tenga permitidas las conexiones.

**Paso 3. Comprobar desde cada laptop que la Mac responde.**

```powershell
# Windows (PowerShell)
Test-NetConnection 192.168.1.50 -Port 50051
Test-NetConnection 192.168.1.50 -Port 50052
```
```bash
# macOS o Linux
nc -vz 192.168.1.50 50051
nc -vz 192.168.1.50 50052
```

Las dos deben decir que la conexión fue exitosa. Si fallan, el problema es de red o firewall, no del sistema.

**Paso 4. Levantar los workers de cada laptop.** Cambiar la IP por la de la Mac y el nombre por el de cada quien:

```powershell
# Windows (PowerShell)
$env:COORDINATOR_ADDR = "192.168.1.50:50051"
$env:DATA_SERVICE_ADDR = "192.168.1.50:50052"
$env:EQUIPO = "Laptop de Axel"
docker compose up -d --no-deps --scale worker=2 worker
docker compose logs -f worker
```
```bash
# macOS o Linux
COORDINATOR_ADDR=192.168.1.50:50051 DATA_SERVICE_ADDR=192.168.1.50:50052 EQUIPO="Laptop de Jazmin" \
  docker compose up -d --no-deps --scale worker=2 worker
docker compose logs -f worker
```

`--no-deps` evita que la laptop levante su propio coordinador y su propia base. En el log de cada worker debe aparecer primero `descargado objetos.csv`, `descargado recortes.npy` y `datos listos`, después `nodo … registrado en la base como parte del equipo 'Laptop de Axel'` y por último el registro con el coordinador.

**Paso 5. Verificar que están los tres.** En la Mac:

- Abrir <http://localhost:8000> (desde las laptops, `http://192.168.1.50:8000`). Deben aparecer tres grupos de carriles: Mac de Johann, Laptop de Axel y Laptop de Jazmin, con 2 nodos cada uno.
- `docker compose run --rm herramientas python scripts/ver_bd.py` debe listar los 6 nodos agrupados por computadora.

**Paso 6. Correr el conjunto de referencia.** En la Mac:

```bash
docker compose run --rm herramientas python scripts/enviar_referencia.py --esperar
```

Al terminar imprime el tiempo total y la tabla de resultados, que también se agrega a `reportes/bitacora_resultados.csv`.

**Paso 7. Demostración de caída entre computadoras.** Mientras corre una CNN en una laptop (se ve en el dashboard), Axel apaga su wifi o corre `docker compose stop worker`. Qué debe verse:

1. En unos 6 s el log del coordinador dice `nodo … CAÍDO` y en el dashboard el carril de la laptop se raya en rojo.
2. La CNN vuelve a la cola (`reasignado`) y la toma un nodo de otra computadora como intento 2.
3. En el log del nodo que la tomó aparece `checkpoint de la época N traído de la base (lo guardó …)`: continúa desde donde iba, aunque el checkpoint se hizo en otra computadora.
4. Al final, `ver_bd.py --resultados` muestra un solo resultado por trabajo.

**Paso 8. Revisar los resultados guardados en la Mac.**

```bash
docker compose run --rm herramientas python scripts/ver_bd.py --resultados
docker compose run --rm herramientas python scripts/comparar_metricas.py --fuente bd
```

`--fuente bd` compara contra la línea base los resultados guardados en la base central, que incluyen los de las tres computadoras; no hace falta copiar las carpetas `results/` de las laptops. Para llevarse una copia de las bases, ver la sección 6.4.

**Paso 9. Apagar.** En cada laptop: `docker compose down`. En la Mac: `docker compose down` (sin `-v` si queremos conservar las bases).

**Qué cambia respecto a una sola máquina**

- **Arquitectura del procesador.** Las Mac con chip Apple son ARM, y para ARM PyTorch publica la versión 2.4.1 de CPU sin el sufijo `+cpu`. Por eso `requirements-node.txt` fija `torch==2.4.1+cpu` en x86_64 y `torch==2.4.1` en aarch64: es la misma versión en las dos. Entre x86 y ARM los resultados de punto flotante pueden variar un poco; las tolerancias de la sección 9.4 lo cubren para MLP y CNN.
- **La Mac es indispensable.** Si se apaga la Mac se detiene todo, porque ahí están el coordinador y la base. Si se apaga una laptop, el sistema sigue con las otras dos computadoras.
- **Medición.** T_base se mide en una sola máquina, así que una corrida con tres computadoras compara hardware distinto. Por eso la reportamos aparte, como el experimento E6 (sección 9.6), y no la mezclamos con las mediciones de 1, 2 y 4 nodos en la Mac.

# 9. Medición de tiempos y bitácora de experimentos

## 9.1 Cómo medimos

**reducción (%) = (T_base − T_distribuido) / T_base × 100**

(En el enunciado el × 100 aparece dentro del denominador; es un error de formato.)

- **T_base:** los 34 trabajos en secuencia, sin coordinador ni gRPC, en un contenedor con los mismos límites que un nodo (2 CPU, 3 GB): `docker compose run --rm baseline python scripts/correr_baseline.py --repeticiones 3`. Escribe `reportes/baseline_tiempos.csv` y `reportes/baseline_metricas.csv`.
- **T_distribuido:** los mismos 34 trabajos por el sistema, **contando el arranque de los contenedores**: `python scripts/medir.py --nodos 1 2 4 --repeticiones 3`. Antes de cada repetición hace `docker compose down -v` y `docker compose run --rm limpiar`; si no, la idempotencia reutilizaría los resultados y el tiempo saldría casi en cero. Escribe `reportes/tiempos.csv` y, con `--grafica`, `reportes/tiempos.png`.
- Mismos datos (SHA-256 en `data/VERSION.json`), misma partición, misma semilla (42) y mismo `experimentos/referencia.json` en todas las mediciones. Reportamos promedio y desviación estándar muestral.
- **Calibración previa:** `docker compose run --rm baseline python scripts/correr_baseline.py --solo cnn --uno` corre una CNN para ver cuánto dura. El enunciado pide que una CNN dure al menos un minuto. Con 10 épocas, las CNN de 64 px duraron entre 182.4 y 240.8 s, pero las de 32 px (R-27, R-29, R-31 y R-33) duraron entre 21.7 y 50.0 s, por debajo del minuto. Dentro del sistema, en cambio, compartiendo el nodo con otros trabajos, las 8 CNN duraron entre 100.2 y 440.0 s (sección 9.5).

Equipo de medición: MacBook Air con chip Apple M3 (8 núcleos), 16 GB de RAM, macOS 15.7.3. Docker Desktop tenía asignadas las 8 CPU y 11.6 GB de memoria. Todas las mediciones (línea base y 1, 2 y 4 nodos) se hicieron en esa misma máquina.

## 9.2 Tiempos

| Configuración | Rep. 1 (s) | Rep. 2 (s) | Rep. 3 (s) | Promedio (s) | Desv. est. (s) | Reducción (%) |
|-----------------------|----------|----------|----------|------------|--------------|-------------|
| T_base (sin distribuir) | 1 058.9 | 1 076.8 | 974.9 | 1 036.8 | 54.4 | — |
| 1 nodo | 1 049.0 | 1 007.3 | 1 028.0 | 1 028.1 | 20.9 | 0.8 |
| 2 nodos | 728.3 | 794.5 | 723.2 | 748.7 | 39.8 | 27.8 |
| 4 nodos | 646.7 | 672.8 | 695.4 | 671.6 | 24.4 | 35.2 |

Aceleración (T_base / T_distribuido): 1.01× con 1 nodo, 1.38× con 2 y 1.54× con 4. Eficiencia (aceleración / nodos): 1.01, 0.69 y 0.39. La variación entre repeticiones fue baja (coeficiente de variación entre 2.0 % y 5.3 %).

![Tiempo del conjunto de referencia con y sin distribuir](img/tiempos.png)

**¿Por qué con 1 nodo casi no cambia?** Lo esperábamos: un nodo tiene los mismos 2 CPU que la línea base. Corre hasta 4 trabajos a la vez gracias al bulkhead, pero se reparten los mismos núcleos, y además se paga el arranque de los contenedores y gRPC. Salió 0.8 % más rápido, prácticamente lo mismo.

**¿Por qué con 4 nodos no es 4 veces más rápido?** Vimos dos razones en los datos:

1. **El trabajo está concentrado en pocas tareas.** En la repetición 1 de la línea base, las 8 CNN sumaron 1 025.8 de los 1 058.9 s (97 %) y solo las 4 CNN de 64 px sumaron 885.0 s. Cada nodo corre una CNN a la vez (`SLOTS_CNN=1`), así que aunque las lineales y las MLP terminan en el primer minuto, el tiempo total lo deciden las CNN. En el avance de la corrida con 4 nodos se ve claramente: al minuto ya había 19 trabajos terminados, y entre los 360 y los 540 s solo quedaban 4 trabajos corriendo, con la cola ya vacía.
2. **Los 4 nodos comparten la misma laptop.** Con un reparto perfecto, 4 nodos tardarían alrededor de un cuarto de T_base (unos 260 s). Tardaron 671.6 s, lo que indica que cada CNN corrió más lento que en la línea base. Docker tenía 8 CPU, así que 4 nodos de 2 CPU ocupan la máquina entera, y el M3 tiene 4 núcleos de rendimiento y 4 de eficiencia, que son más lentos. Además, la MacBook Air no tiene ventilador y con carga sostenida puede bajar su velocidad. Con 1 nodo, en cambio, solo se usaban 2 de esos núcleos.

**Ojo: varía entre sesiones.** Al día siguiente repetimos la configuración de 4 nodos (experimento E5-a) y tardó 560.5 s en lugar de 671.6 s, con el mismo código, los mismos datos y el mismo equipo. La tabla de arriba es válida porque T_base y las corridas con 1, 2 y 4 nodos se midieron en una sola sesión, una detrás de otra. Lo que no se debe hacer es mezclar mediciones de días distintos.

Con hardware separado para cada nodo (por ejemplo, la corrida con las tres computadoras de la sección 8.4) se esperaría una reducción mayor, pero eso ya no sería una comparación sobre el mismo equipo.

**Duración por trabajo en la línea base** (las 3 repeticiones; sirve para fijar los plazos):

| Modelo | Trabajos | Mínimo (s) | Promedio (s) | Máximo (s) | Plazo sugerido, 3 × máximo (s) | Plazo usado en la medición (s) |
|---------|----------|----------|------------|----------|------------------------------|------------------------------|
| lineal | 8 | 0.0 | 0.0 | 0.1 | 1 | 120 |
| mlp | 18 | 0.8 | 1.8 | 3.0 | 10 | 900 |
| cnn | 8 | 21.7 | 125.5 | 240.8 | 723 | 1 800 |

Las mediciones se hicieron con los plazos originales (`TIMEOUT_LINEAL_S=120`, `TIMEOUT_MLP_S=900`, `TIMEOUT_CNN_S=1800`) y ningún trabajo llegó al plazo. Los plazos sugeridos por la regla de 3 × máximo salen muy justos para lineal y MLP, porque en la línea base cada trabajo corre solo, mientras que en un nodo comparte la CPU con hasta otros 3.

## 9.3 Cálculo de la mejora

Usamos tres medidas. Las tres salen de los promedios de la tabla anterior, medidos en la misma sesión:

- **Reducción de tiempo** = (T_base − T_distribuido) / T_base × 100. Es la que pide el enunciado: qué porcentaje del tiempo nos ahorramos.
- **Aceleración** (*speedup*) = T_base / T_distribuido. Cuántas veces más rápido terminó.
- **Eficiencia** = aceleración / número de nodos. Qué tan bien aprovechamos cada nodo; 1 sería perfecto.

Paso a paso con 4 nodos:

| Cálculo | Operación | Resultado |
|----------------------|------------------------------------------|--------------|
| Tiempo ahorrado | 1 036.8 − 671.6 | 365.2 s |
| Reducción | 365.2 / 1 036.8 × 100 | **35.2 %** |
| Aceleración | 1 036.8 / 671.6 | **1.54×** |
| Eficiencia | 1.54 / 4 | **0.39** |
| Tiempo ideal (reparto perfecto) | 1 036.8 / 4 | 259.2 s |

| Nodos | T_distribuido (s) | Reducción | Aceleración | Eficiencia |
|------------|----------------------|--------------|--------------|--------------|
| 1 | 1 028.1 | 0.8 % | 1.01× | 1.01 |
| 2 | 748.7 | 27.8 % | 1.38× | 0.69 |
| 4 | 671.6 | 35.2 % | 1.54× | 0.39 |

**Ley de Amdahl.** Dice que si solo una fracción *p* del trabajo se puede hacer en paralelo, con *N* nodos la aceleración máxima es S = 1 / ((1 − p) + p / N). Despejando *p* con nuestra medición de 4 nodos (S = 1.54): 1 / 1.54 = 0.649 = 1 − 0.75 p, así que **p ≈ 0.47**. Es decir, el sistema se comportó como si solo el 47 % del trabajo se hubiera podido repartir. Con esa *p*, ni con nodos infinitos pasaríamos de 1 / (1 − 0.47) ≈ 1.9×. Con 2 nodos la misma cuenta da p ≈ 0.56.

Que *p* baje al pasar de 2 a 4 nodos nos dice que el límite no es solo la parte que no se puede repartir (el arranque y la última CNN larga que se queda corriendo sola), sino también que los 4 nodos compiten por la misma laptop. Las dos razones las explicamos en la sección 9.2. Por eso esperamos que con nodos en computadoras distintas (sección 8.4) la eficiencia suba; el resultado se registrará en el experimento E6.

## 9.4 Métricas: local contra distribuido

`docker compose run --rm herramientas python scripts/comparar_metricas.py` compara `reportes/baseline_metricas.csv` con `results/*/metrics.json` y escribe `reportes/comparacion_metricas.csv`. Termina con error si algún trabajo queda fuera de tolerancia o no tiene resultado. Las tolerancias que usa (`TOLERANCIAS` en el script):

| Modelo | Métrica | Tolerancia | Por qué |
|---------|-------------------|------------------------------------------|------------------------------------------|
| lineal | RMSE, R² | diferencia ≤ 1e-6 | scikit-learn con los mismos datos da exactamente lo mismo |
| mlp | RMSE | diferencia ≤ 1 % del valor local | Con semilla y mismos hilos esperamos igualdad; el margen cubre redondeos de CPU |
| mlp | R² | diferencia ≤ 0.01 | Igual |
| cnn | Exactitud | diferencia ≤ 0.01 | Igual |
| cnn | Matriz de confusión | suma de diferencias ≤ 1 % de las muestras de prueba | Igual |

Al probar los 8 trabajos lineales con datos sintéticos, la diferencia entre la línea base y el `runner` del nodo fue exactamente 0.

**Mejor configuración de cada grid.** La eligen el coordinador (evento `grid_terminado`) y `enviar_referencia.py` con el criterio de validación. En las 3 repeticiones de la línea base y en las 9 corridas distribuidas salieron los mismos tres trabajos, con el mismo valor de validación hasta la última cifra (por ejemplo, `84.62677336956573` para la MLP):

| Modelo | Mejor configuración | `job_id` | Validación | Prueba (línea base) |
|---------|-----------------------------------|-------------------------|---------------|----------------------|
| Lineal | R-08: lasso, alpha 10 | `lineal-26e2e0f9b15a578d` | RMSE 165.97 | RMSE 260.37 · R² 0.040 |
| MLP | R-22: [128,64], lr 0.001, 50 épocas | `mlp-0d825e5e784fb9e5` | RMSE 84.63 | RMSE 63.75 · R² 0.942 |
| CNN | R-33: 32 filtros, lr 0.01, img 32 | `cnn-d759d6d9e43aa3aa` | exactitud 0.844 | exactitud 0.745 |

Además, las métricas de los 34 trabajos fueron idénticas en las 3 repeticiones de la línea base, lo que confirma la reproducibilidad con semilla. Después comparamos con `comparar_metricas.py` los 34 resultados de la última corrida con 4 nodos contra la línea base:

| Modelo | Trabajos | Dentro de tolerancia | Fuera | Diferencia máxima |
|---------|----------|---------------------------|---------------------------|---------------------------|
| Lineal | 8 | 8 | 0 | 0 |
| MLP | 18 | 18 | 0 | 0 |
| CNN | 8 | 8 | 0 | 0 |

Los 34 quedaron dentro de tolerancia y con diferencia máxima 0: el sistema distribuido dio **exactamente** las mismas métricas que la ejecución local, aunque cada trabajo corrió en un contenedor distinto y junto con otros trabajos. Esto confirma que la semilla, el barajado con generador propio y el mismo número de hilos (`TORCH_THREADS=2`) hacen el resultado independiente del nodo.

## 9.5 Conjunto de referencia (34 trabajos)

Lote `experimentos/referencia.json`, semilla 42, `data_version = v1.0-mini`. Los `job_id` los calculamos con `common/job_id.py` y coinciden con los que devuelve el coordinador (`enviar_referencia.py` lo verifica en cada envío). Configuración fija: lineal con `normalizar=true` y `objetivo=puntos_lidar`; MLP con `batch_size=64`, `normalizar=true` y `objetivo=puntos_lidar`; CNN con `epochs=10` y `batch_size=64`. Los resultados de abajo son de una corrida del conjunto por el sistema con 4 nodos, que tardó 589.3 s en total; sus métricas son idénticas a las de la línea base. En validación se muestra el RMSE (lineal y MLP) o la exactitud (CNN); en prueba, RMSE · R² (lineal y MLP) o la exactitud (CNN). El nodo son los primeros 6 caracteres del id del contenedor que corrió el trabajo, y el tiempo (en segundos) es lo que tardó ahí, compartiendo la CPU con hasta otros 3 trabajos (por eso es mayor que en la línea base). Los 4 nodos se repartieron 10, 9, 8 y 7 trabajos sin que nadie los asignara a mano: es el efecto de los consumidores competidores.

| ID | Configuración | `job_id` | Val. | Prueba | Nodo | Seg. |
|-------|----------------------|---------------------------|--------|---------------|---------|-------|
| R-01 | ridge, alpha 0.01 | `lineal-fc2369c6c57f4938` | 169.63 | 264.31 · 0.011 | `a0db75` | 7.8 |
| R-02 | ridge, alpha 0.1 | `lineal-f283871ac59e7731` | 169.63 | 264.31 · 0.011 | `31ea78` | 7.0 |
| R-03 | ridge, alpha 1 | `lineal-1089e7fed6285bdc` | 169.63 | 264.30 · 0.011 | `b2425e` | 7.1 |
| R-04 | ridge, alpha 10 | `lineal-a58a208649f75014` | 169.58 | 264.26 · 0.011 | `b681c5` | 7.7 |
| R-05 | lasso, alpha 0.01 | `lineal-187f71425e81c4dd` | 169.63 | 264.30 · 0.011 | `31ea78` | 7.5 |
| R-06 | lasso, alpha 0.1 | `lineal-fd5467da12a7c123` | 169.58 | 264.26 · 0.011 | `b2425e` | 6.3 |
| R-07 | lasso, alpha 1 | `lineal-ed6403d486f4c5fc` | 169.15 | 263.84 · 0.015 | `a0db75` | 7.9 |
| R-08 | lasso, alpha 10 | `lineal-26e2e0f9b15a578d` | 165.97 | 260.37 · 0.040 | `b681c5` | 8.5 |
| R-09 | [32], lr 0.001, 20 ép. | `mlp-1cf1d0bbfcdc490b` | 156.03 | 211.40 · 0.367 | `a0db75` | 16.2 |
| R-10 | [32], lr 0.001, 50 ép. | `mlp-baeaccd1499b42bd` | 223.77 | 238.14 · 0.197 | `a0db75` | 26.4 |
| R-11 | [32], lr 0.01, 20 ép. | `mlp-f92822134933b9bf` | 478.86 | 202.50 · 0.420 | `31ea78` | 17.1 |
| R-12 | [32], lr 0.01, 50 ép. | `mlp-0ba3c5bf4c34c938` | 542.33 | 170.52 · 0.588 | `31ea78` | 26.6 |
| R-13 | [32], lr 0.1, 20 ép. | `mlp-b84fd1d679b6f32c` | 166.83 | 270.63 · -0.037 | `b2425e` | 16.8 |
| R-14 | [32], lr 0.1, 50 ép. | `mlp-935adc8c561aeace` | 159.50 | 266.49 · -0.005 | `b2425e` | 26.3 |
| R-15 | [64,32], lr 0.001, 20 ép. | `mlp-6af3513c68127cba` | 206.33 | 107.36 · 0.837 | `b681c5` | 22.9 |
| R-16 | [64,32], lr 0.001, 50 ép. | `mlp-49f3fef7cf703808` | 174.61 | 73.24 · 0.924 | `b681c5` | 39.0 |
| R-17 | [64,32], lr 0.01, 20 ép. | `mlp-b04afe1034070120` | 616.02 | 150.95 · 0.677 | `a0db75` | 15.9 |
| R-18 | [64,32], lr 0.01, 50 ép. | `mlp-0d1320bd09b1b93c` | 817.90 | 150.56 · 0.679 | `b2425e` | 36.8 |
| R-19 | [64,32], lr 0.1, 20 ép. | `mlp-963cabe6b66be4e4` | 165.97 | 270.63 · -0.037 | `31ea78` | 17.6 |
| R-20 | [64,32], lr 0.1, 50 ép. | `mlp-7b0eb023af287e8d` | 159.45 | 266.87 · -0.008 | `b681c5` | 31.8 |
| R-21 | [128,64], lr 0.001, 20 ép. | `mlp-cd9f4c0c2077ea20` | 93.89 | 79.30 · 0.911 | `b2425e` | 33.1 |
| R-22 | [128,64], lr 0.001, 50 ép. | `mlp-0d825e5e784fb9e5` | 84.63 | 63.75 · 0.942 | `31ea78` | 66.4 |
| R-23 | [128,64], lr 0.01, 20 ép. | `mlp-dc0d52c8b8c763b5` | 683.54 | 150.37 · 0.680 | `a0db75` | 38.3 |
| R-24 | [128,64], lr 0.01, 50 ép. | `mlp-f4d3f9930958a322` | 677.41 | 133.27 · 0.749 | `a0db75` | 56.4 |
| R-25 | [128,64], lr 0.1, 20 ép. | `mlp-f0d218af3b9ee4c8` | 169.86 | 272.96 · -0.055 | `31ea78` | 36.3 |
| R-26 | [128,64], lr 0.1, 50 ép. | `mlp-ac16a209fdea7697` | 159.44 | 266.87 · -0.008 | `b681c5` | 45.7 |
| R-27 | 16 filtros, lr 0.001, img 32 | `cnn-75319fe66a7e390e` | 0.799 | 0.715 | `a0db75` | 121.9 |
| R-28 | 16 filtros, lr 0.001, img 64 | `cnn-034da392a8b1223a` | 0.777 | 0.681 | `31ea78` | 440.0 |
| R-29 | 16 filtros, lr 0.01, img 32 | `cnn-61e7037e09747224` | 0.844 | 0.739 | `b2425e` | 106.0 |
| R-30 | 16 filtros, lr 0.01, img 64 | `cnn-e3346ebb1718dc08` | 0.815 | 0.711 | `b681c5` | 424.2 |
| R-31 | 32 filtros, lr 0.001, img 32 | `cnn-45495ec92c40b4f5` | 0.799 | 0.714 | `b2425e` | 100.2 |
| R-32 | 32 filtros, lr 0.001, img 64 | `cnn-e13fd57b3fdecb89` | 0.787 | 0.693 | `a0db75` | 379.3 |
| R-33 | 32 filtros, lr 0.01, img 32 | `cnn-d759d6d9e43aa3aa` | 0.844 | 0.745 | `b2425e` | 124.7 |
| R-34 | 32 filtros, lr 0.01, img 64 | `cnn-51da45a11b6d3b45` | 0.816 | 0.704 | `b2425e` | 256.0 |

**Hipótesis del conjunto de referencia:** (1) con 4 nodos el sistema termina antes que la ejecución secuencial; (2) las métricas distribuidas coinciden con las locales; (3) la MLP supera a la regresión lineal, porque los puntos de lidar no caen en línea recta con la distancia; (4) con `lr=0.1` las MLP son inestables; (5) la CNN con `img=64` supera a `img=32`, porque los peatones lejanos ocupan pocos píxeles. **Conclusión:**

- **(1) Se cumplió.** Con 4 nodos el conjunto terminó 35.2 % más rápido; con 2, 27.8 %.
- **(2) Se cumplió.** Los 34 trabajos dieron en el sistema distribuido exactamente las mismas métricas que en la línea base (diferencia máxima 0).
- **(3) Se cumplió.** La mejor MLP explica el 94.2 % de la variación en prueba (R² 0.942), la mejor regresión lineal apenas el 4 % (R² 0.040). La relación entre distancia, tamaño y puntos de lidar no es lineal.
- **(4) Se cumplió.** Las 6 MLP con `lr=0.1` quedaron con R² de prueba entre −0.055 y −0.005: no aprendieron nada mejor que predecir el promedio.
- **(5) No se cumplió.** En los 4 pares, la CNN con `img=32` tuvo más exactitud en prueba que con `img=64` (0.715 contra 0.681, 0.739 contra 0.711, 0.714 contra 0.693 y 0.745 contra 0.704), y además tardó entre 4 y 11 veces menos.

Un detalle que nos llamó la atención: varias MLP con `lr=0.01` tienen un R² aceptable en prueba (0.42 a 0.75) pero un RMSE enorme en validación (479 a 818). En las dos escenas de validación esas redes hacen predicciones muy desviadas. Elegir el mejor por validación las descarta, que es justo para lo que sirve tener un split de validación aparte.

## 9.6 Experimentos propios

Todos se envían por el sistema (`docker compose run --rm herramientas python scripts/enviar_referencia.py --lote <archivo> --esperar`). Algunos trabajos coinciden con trabajos de la referencia: el sistema **no los vuelve a entrenar** (mismo `job_id`), lo que de paso demuestra la idempotencia.

**E1 — Efecto de normalizar las variables** (`experimentos/E1_normalizar.json`)

| Campo | Contenido |
|---------------|------------------------------------------|
| ID | E1 · `lineal-1c6f3ec1be9b26e6`, `lineal-0c090ea7381f2778`, `lineal-1089e7fed6285bdc` (= R-03), `lineal-04fa31511a60eb0c`, `mlp-b04afe1034070120` (= R-17), `mlp-53669f33e028ac54` |
| Hipótesis | La regresión sin regularizar da exactamente lo mismo con o sin normalizar (sirve para comprobar que el pipeline está bien). Ridge sí cambia, porque castiga igual a todos los coeficientes y la distancia (0–60 m) y la visibilidad (1–4) tienen escalas muy distintas. La MLP sin normalizar converge peor |
| Modelo y datos | Lineal (ninguna, ridge) y MLP · nuScenes v1.0-mini · partición por escena · objetivo `puntos_lidar` |
| Configuración | Lineal: alpha 1, `normalizar` true/false. MLP: [64,32], lr 0.01, 20 épocas, `normalizar` true/false. Semilla 42 |
| Resultados | Ver la tabla de abajo. R-03 y R-17 ya estaban terminados y no se reentrenaron |
| Conclusión | (a) Se cumplió en la práctica; (b) no se notó; (c) no se cumplió: la MLP sin normalizar fue mucho mejor, pero con una sola semilla |

| Trabajo | Variante | Validación (RMSE) | Prueba (RMSE · R²) | Nodo | Tiempo (s) |
|--------------|--------------------------------------|-----------------|------------------|--------------|----------|
| E1-01 | lineal sin regularizar, normalizada | 169.61 | 264.30 · 0.011 | `ec6f37` | 3.9 |
| E1-02 | lineal sin regularizar, sin normalizar | 169.63 | 264.31 · 0.011 | `ec6f37` | 3.9 |
| E1-03 (= R-03) | ridge α 1, normalizada | 169.63 | 264.30 · 0.011 | `b47b9f` | 10.1 |
| E1-04 | ridge α 1, sin normalizar | 169.63 | 264.30 · 0.011 | `ec6f37` | 3.9 |
| E1-05 (= R-17) | MLP [64,32], normalizada | 616.02 | 150.95 · 0.677 | `b47b9f` | 32.3 |
| E1-06 | MLP [64,32], sin normalizar | 85.71 | 90.80 · 0.883 | `ec6f37` | 5.2 |

En las tablas de los experimentos, el nodo son los primeros 6 caracteres del id del contenedor. E1-03 y E1-05 ya estaban terminados desde la medición anterior y no se volvieron a entrenar: su nodo y su tiempo son los de esa corrida.

**Qué aprendimos.** En la regresión sin regularizar, normalizar cambió el RMSE de prueba en apenas 0.01 (de 264.30 a 264.31). No es exactamente igual, como predecíamos, sino una diferencia de redondeo numérico, así que el pipeline está bien. En Ridge tampoco se notó: con 7 679 muestras de entrenamiento, alpha = 1 castiga tan poco que la escala casi no importa. La sorpresa fue la MLP: sin normalizar dio un RMSE de prueba de 90.80 contra 150.95 normalizada, y en validación 85.71 contra 616.02. Pero E4 muestra que esta misma configuración cambia muchísimo con la semilla, así que con una sola corrida por variante no podemos afirmar que no normalizar sea mejor; habría que repetir E1-06 con varias semillas.

**E2 — Predecir log(1 + puntos de lidar)** (`experimentos/E2_log_objetivo.json`)

| Campo | Contenido |
|---------------|------------------------------------------|
| ID | E2 · `lineal-84305f35d7438ab3`, `lineal-706c61f4bd1c78a0`, `mlp-ec7fc656c066161a` |
| Hipótesis | Los puntos de lidar tienen cola larga y bajan de forma multiplicativa con la distancia. En logaritmo la relación es casi lineal, así que la regresión lineal mejorará mucho su R² y su `rmse_original`; la MLP mejorará menos porque ya captura parte de la curva |
| Modelo y datos | Lineal (ridge) y MLP · nuScenes v1.0-mini · partición por escena · objetivo `log_puntos_lidar`; se compara con R-02, R-03 y R-17 |
| Configuración | Ridge con alpha 0.1 y 1; MLP [64,32], lr 0.01, 20 épocas. Semilla 42 |
| Resultados | Ver la tabla de abajo |
| Conclusión | Se cumplió para la regresión lineal; la MLP mejoró todavía más de lo esperado |

| Trabajo | Modelo | R² (escala log, prueba) | RMSE en escala original (prueba) | El mismo modelo con el objetivo original |
|---------|--------------------|-----------------------|--------------------------------|----------------------------------------|
| E2-01 | ridge α 0.1 | 0.665 | 244.56 | R-02: 264.31 (R² 0.011) |
| E2-02 | ridge α 1 | 0.665 | 244.57 | R-03: 264.30 (R² 0.011) |
| E2-03 | MLP [64,32], lr 0.01 | 0.827 | 72.15 | R-17: 150.95 (R² 0.677) |

Los tres corrieron en el nodo `164e13` en 2.2, 2.1 y 3.3 s.

**Qué aprendimos.** En escala logarítmica la regresión lineal pasa de explicar el 1 % de la variación a explicar el 66.5 %: la relación sí se vuelve casi lineal. Al regresar a la escala original su RMSE baja solo 7.5 % (de 264.3 a 244.6), porque los errores grandes en objetos con muchos puntos pesan mucho en el RMSE. La MLP fue la que más ganó, al revés de lo que esperábamos: su RMSE en escala original bajó 52 % (de 150.95 a 72.15), y en validación pasó de 616.02 a 91.64, así que el logaritmo también eliminó las predicciones desviadas que veíamos en las escenas de validación.

**E3 — Profundidad de la CNN y aumento de datos** (`experimentos/E3_cnn_arquitectura.json`)

| Campo | Contenido |
|---------------|------------------------------------------|
| ID | E3 · `cnn-0cbd8a6e9bfe7ddf`, `cnn-bcfcf62e25c0fe83`, `cnn-3e3e8de584859efe`, `cnn-94fe92d07305c796` |
| Hipótesis | Una tercera capa convolucional mejora la exactitud con `img=64`, sobre todo en peatones (siluetas delgadas). El volteo horizontal reduce la diferencia entre entrenamiento y validación porque la mini tiene pocas escenas. Tres capas tardan más por época |
| Modelo y datos | CNN · nuScenes v1.0-mini · `recortes.npy` · partición por escena · 3 clases |
| Configuración | 32 filtros, lr 0.001, img 64, 10 épocas; `capas_conv` 2 o 3 × `aumentar` false o true. Semilla 42 |
| Resultados | Ver la tabla de abajo |
| Conclusión | (a) Se cumplió: la tercera capa sube 4.8 puntos y mejora peatones; (b) no se notó efecto del volteo (cambió 0.3 puntos o menos); (c) se cumplió: tarda 21–24 % más |

| Trabajo | Capas | Volteo | Exactitud val. | Exactitud prueba | Peatones bien clasificados (prueba) | Nodo | Tiempo (s) |
|---------|---------|---------|--------------|----------------|-----------------------------------|--------------|----------|
| E3-01 | 2 | no | 0.787 | 0.693 | 25.5 % | `ec6f37` | 380.7 |
| E3-02 | 2 | sí | 0.780 | 0.690 | 25.5 % | `164e13` | 375.5 |
| E3-03 | 3 | no | 0.838 | 0.741 | 31.9 % | `c6baa6` | 461.6 |
| E3-04 | 3 | sí | 0.842 | 0.739 | 31.6 % | `17be3f` | 465.4 |

**Qué aprendimos.** La tercera capa subió la exactitud de prueba de 0.693 a 0.741 y los peatones bien clasificados de 25.5 % a 31.9 %. El volteo horizontal no ayudó: en los dos pares la diferencia es de 0.3 puntos o menos. Los peatones son, por mucho, la clase difícil: en E3-03, de 1 022 peatones de prueba, 540 se clasificaron como vehículo. Los tiempos se midieron con las 4 CNN corriendo a la vez, una por nodo. Aun así, la mejor CNN de todo el proyecto sigue siendo R-33 (32 px, 2 capas, lr 0.01), con exactitud de validación 0.844 contra 0.842 de E3-04.

**Un límite de la idempotencia que encontramos aquí.** E3-01 es exactamente el mismo entrenamiento que R-32 (los valores `capas_conv=2` y `aumentar=false` son los de por defecto) y dio las mismas métricas (0.693 en prueba). Pero tiene otro `job_id`, porque la configuración se escribió con más llaves y el hash no sabe que esas llaves tienen su valor por defecto. Lo resolvería que el coordinador completara los valores por defecto antes de calcular el `job_id`; no lo hicimos porque obligaría al coordinador a conocer la configuración de cada pipeline.

**E4 — Sensibilidad a la semilla** (`experimentos/E4_semillas.json`)

| Campo | Contenido |
|---------------|------------------------------------------|
| ID | E4 · `mlp-9c3729e63187ad62` (s=1), `mlp-2b9f0d4d3a081413` (s=2), `mlp-8f2ac1a430245803` (s=3), `mlp-672f76e4eb3ee5b4` (s=4), `mlp-0af35b327f796539` (s=5) |
| Hipótesis | Con la misma semilla el resultado es idéntico, pero entre semillas distintas el RMSE varía. Esa variación indica si las diferencias entre configuraciones del grid son reales o ruido, y si la tolerancia de 1 % es razonable |
| Modelo y datos | MLP · nuScenes v1.0-mini · partición por escena · objetivo `puntos_lidar` |
| Configuración | [64,32], lr 0.01, 20 épocas, batch 64; semillas 1 a 5 |
| Resultados | Ver la tabla de abajo |
| Conclusión | Se cumplió, y la variación es mucho mayor de lo que pensábamos: el RMSE de prueba va de 131.7 a 253.3 según la semilla |

| Semilla | Validación (RMSE) | Prueba (RMSE) | Prueba (R²) | Nodo | Tiempo (s) |
|---------------------|-----------------|--------------|-----------|--------------|----------|
| 1 | 627.60 | 226.04 | 0.277 | `ec6f37` | 6.0 |
| 2 | 670.35 | 253.27 | 0.092 | `ec6f37` | 6.0 |
| 3 | 1 685.02 | 198.94 | 0.440 | `c6baa6` | 5.9 |
| 4 | 422.45 | 176.20 | 0.561 | `c6baa6` | 5.9 |
| 5 | 189.17 | 131.68 | 0.755 | `164e13` | 5.0 |
| Promedio ± desv. est. | 718.92 ± 572.84 | 197.23 ± 46.67 | 0.42 ± 0.25 | — | — |

(Con la semilla 42 de la referencia, R-17 dio 616.02 en validación, 150.95 en prueba y R² 0.677).

**Qué aprendimos.** Con exactamente la misma configuración, cambiar solo la semilla mueve el RMSE de prueba un 24 % (coeficiente de variación) y el R² entre 0.09 y 0.76. Eso tiene dos consecuencias. Primero, en el grid, una diferencia entre configuraciones de esta MLP más chica que unos 47 puntos de RMSE puede ser pura suerte de la semilla; para elegir con confianza habría que correr cada configuración con varias semillas (el sistema lo hace fácil: cada semilla es un trabajo más). Segundo, la tolerancia de 1 % para comparar local contra distribuido es estricta pero correcta: compara la *misma* semilla, y ahí obtuvimos diferencia 0. La variación grande de esta configuración (lr 0.01) también explica la sorpresa de E1.

**E5 — Política de despacho y bulkhead de CNN** (experimento del sistema)

| Campo | Contenido |
|---------------|------------------------------------------|
| ID | E5-a (LPT, `SLOTS_CNN=1`), E5-b (FIFO, `SLOTS_CNN=1`), E5-c (LPT, `SLOTS_CNN=2`); los mismos 34 `job_id` de la referencia |
| Hipótesis | Despachar primero los trabajos pesados reduce el tiempo total frente a FIFO. Permitir 2 CNN a la vez por nodo no ayuda con 2 CPU por contenedor, porque compiten por los mismos núcleos |
| Modelo y datos | Los 34 trabajos de referencia con 4 nodos |
| Configuración | `python scripts/medir.py --nodos 4 --repeticiones 3 --etiqueta E5-a`; `--etiqueta E5-b --env DESPACHO=fifo`; `--etiqueta E5-c --env SLOTS_CNN=2` |
| Resultados | Ver la tabla de abajo. Todas las corridas terminaron sin fallos ni reasignaciones y eligieron los mismos mejores modelos que la línea base, con valores idénticos |
| Conclusión | (a) No se cumplió: medidas en la misma sesión, LPT y FIFO tardaron prácticamente lo mismo (560.5 y 561.1 s). (b) Se cumplió: 2 CNN por nodo no redujo el tiempo (577.4 s). Detalle abajo |

| Variante | Rep. 1 (s) | Rep. 2 (s) | Rep. 3 (s) | Promedio (s) | Desv. est. (s) | Reducción (%) |
|----------------------------------------|---------|---------|---------|----------|----------|----------|
| E5-a: LPT, `SLOTS_CNN=1` (repetida en la misma sesión que E5-b y E5-c) | 538.6 | 562.4 | 580.5 | 560.5 | 21.0 | 45.9 |
| E5-b: FIFO, `SLOTS_CNN=1` | 552.4 | 564.4 | 566.3 | 561.1 | 7.5 | 45.9 |
| E5-c: LPT, `SLOTS_CNN=2` | 570.6 | 580.8 | 580.7 | 577.4 | 5.8 | 44.3 |
| *Referencia: LPT, `SLOTS_CNN=1` medida en la sesión anterior (sección 9.2)* | 646.7 | 672.8 | 695.4 | 671.6 | 24.4 | 35.2 |

**Lo que nos pasó.** La primera vez comparamos E5-b y E5-c contra la medición de 4 nodos de la sección 9.2, y parecía que FIFO y las 2 CNN por nodo ganaban por más de 90 s. Pero esa medición era de otra sesión (la noche anterior), y las dos nuevas se habían medido seguidas al día siguiente. Para separar el efecto de la política del efecto del momento, repetimos E5-a en la misma sesión que las otras dos. Salió 560.5 s: prácticamente igual que FIFO.

**Conclusiones.**

- **La política de despacho no cambió nada en este conjunto.** LPT y FIFO difieren en 0.6 s, mucho menos que la desviación estándar (21.0 y 7.5 s). El avance de la cola también fue casi idéntico: a los 60 s había 22 trabajos terminados en los dos casos. Tiene sentido: las 8 lineales y las 18 MLP suman unos 32 s en la línea base y terminan en el primer minuto con cualquier orden; lo que decide el tiempo total son las 4 CNN de 64 px, que se reparten igual en ambos casos.
- **Dos CNN por nodo no ayudan,** como esperábamos: 577.4 s contra 560.5 s, ligeramente peor. Cada contenedor tiene 2 CPU, así que dos CNN al mismo tiempo solo se reparten esos núcleos.
- **En una laptop, solo se pueden comparar mediciones de la misma sesión.** La misma configuración tardó 671.6 s una noche y 560.5 s al día siguiente: unos 110 s de diferencia, más que la que buscábamos medir. Probablemente influyen la temperatura del equipo (la MacBook Air no tiene ventilador) y los programas abiertos. Por eso en la sección 9.2 comparamos solo mediciones hechas en la misma sesión.

**E6 — Las tres computadoras** (experimento del sistema)

| Campo | Contenido |
|---------------|------------------------------------------|
| ID | E6 · los mismos 34 `job_id` de la referencia |
| Hipótesis | Con nodos en computadoras distintas, cada nodo deja de competir por la CPU de una sola laptop, así que la eficiencia por nodo será mayor que la de 4 nodos en la Mac (0.39). Además, si se cae una laptop a media CNN, el trabajo continúa en otra computadora desde el checkpoint guardado en la base central |
| Modelo y datos | Los 34 trabajos de referencia; datos descargados de la base central por las laptops |
| Configuración | Mac de Johann con 2 workers, laptop de Axel con 2 y laptop de Jazmin con 2 (sección 8.4); semilla 42 |
| Hardware | [Por llenar tras ejecución: procesador, núcleos y RAM de cada laptop] |
| Resultados | Tiempo total: [Por llenar tras ejecución]. Trabajos por computadora: [Por llenar tras ejecución]. Época desde la que continuó el trabajo reasignado: [Por llenar tras ejecución]. `comparar_metricas.py --fuente bd`: [Por llenar tras ejecución] |
| Conclusión | [Por llenar tras ejecución] |

## 9.7 Lo que ya comprobamos y lo que falta

**Ya comprobado en la Mac con datos reales:** las pruebas automáticas (incluidas las de MLP y CNN con PyTorch), la preparación de nuScenes mini con partición por escena, T_base con 3 repeticiones, T_distribuido con 1, 2 y 4 nodos (3 repeticiones cada uno, sin fallos ni reasignaciones) y la reproducibilidad con semilla: los 34 resultados distribuidos son idénticos a la línea base; además, los cinco experimentos propios y una corrida del conjunto de referencia por el sistema para registrar el nodo y el tiempo de cada trabajo. Antes, con el pipeline falso, también comprobamos la reasignación por caída, la reanudación desde checkpoint, la recuperación del coordinador con `kill -9` y la idempotencia.

**Comprobado después, al agregar la base central:** las 63 pruebas automáticas; una integración con el coordinador, el servicio de datos y tres workers con el nombre de cada computadora, en la que el worker sin datos los descargó de la base y la caída de uno se detectó y su trabajo se reasignó; y la prueba de la sección 6.3 (un checkpoint guardado por un nodo y continuado por otro sin carpeta compartida, un checkpoint viejo rechazado y un resultado repetido descartado). Las mediciones de las secciones 9.2 a 9.6 son de antes de agregar la base central; con ella, cada nodo además sube un checkpoint por época, y ese costo no lo hemos medido.

**Falta:** la corrida con las tres computadoras y sus mediciones (experimento E6) y ensayar las demos con los datos reales antes de la presentación (el guion está en el libreto).
