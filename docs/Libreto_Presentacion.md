---
title: "Libreto de la presentación"
subtitle: "Servidor distribuido de pipelines de entrenamiento sobre nuScenes · Axel, Jazmin y Johann"
---

# Cómo usar este libreto

La presentación dura unos **28 minutos**: 15 de explicación, 11 de demostración en vivo con las tres computadoras y 2 de cierre. Cada parte dice **quién habla**, **qué mostrar** y **qué decir**. No hay que leerlo palabra por palabra: las frases en cursiva son la idea que no puede faltar. Las secciones que se mencionan son las del documento.

| Parte | Quién | Minutos |
|---|---|---|
| 1. Apertura y problema | Axel | 1 |
| 2. Conceptos: middleware y comunicación | Axel | 2 |
| 3. Arquitectura en tres computadoras | Jazmin | 2 |
| 4. Fase 1: Coordinador | Axel | 3 |
| 5. Fase 2: Nodos y Docker | Jazmin | 3 |
| 6. Fase 3: Datos y modelos | Johann | 2 |
| 7. Resultados y cálculo de la mejora | Johann | 2 |
| 8. Demostración en vivo | Los tres | 11 |
| 9. Experimentos y cierre | Johann y Axel | 2 |

# Antes de empezar (20 minutos antes)

Los pasos completos están en la sección 8.4 del documento. Resumen:

**Mac de Johann** (máquina principal):

```
ipconfig getifaddr en0                 # anotar la IP, por ejemplo 192.168.1.50
docker compose down -v
docker compose run --rm limpiar
docker compose up -d --scale worker=2
docker compose ps
```

**Laptops de Axel y Jazmin** (cada quien con su nombre y la IP de la Mac):

```
$env:COORDINATOR_ADDR = "192.168.1.50:50051"
$env:DATA_SERVICE_ADDR = "192.168.1.50:50052"
$env:EQUIPO = "Laptop de Axel"
docker compose up -d --no-deps --scale worker=2 worker
```

Revisar en el dashboard que aparezcan las tres computadoras con 2 nodos cada una. Dejar abiertas en la Mac:

- **Navegador:** <http://localhost:8000> (dashboard), en pantalla completa.
- **Terminal 1:** `docker compose logs -f coordinator` (Axel la narra).
- **Terminal 2:** libre, para los comandos de la demo (Jazmin la maneja).
- **El documento** abierto en la sección 9 (tiempos), por si preguntan.

Conectar las tres computadoras a la corriente. Si la red de la escuela no deja que se vean entre sí, usar el hotspot de un celular.

# 1. Apertura y problema — Axel (1 min)

**Mostrar:** portada del documento.

> Construimos un sistema que recibe pedidos de entrenamiento de tres modelos (regresión lineal, MLP y CNN) sobre nuScenes mini, y los reparte entre varios nodos en contenedores Docker que corren en nuestras tres computadoras.
>
> *El objetivo tiene dos partes: que termine más rápido que correr todo en secuencia, y que siga funcionando aunque algo falle.*
>
> Nos dividimos en tres fases: yo hice el coordinador, Jazmin los nodos y Docker, y Johann los datos y los modelos. El contrato inicial, la integración, la base de datos central, las mediciones, los experimentos y el dashboard los hicimos entre los tres.

# 2. Conceptos: middleware y comunicación — Axel (2 min)

**Mostrar:** la tabla de tipos de comunicación (sección 3.3).

> El **middleware** es la capa entre nuestro programa y la red. Usamos **gRPC**: escribimos un contrato en un archivo `.proto`, gRPC genera el código, los mensajes viajan en binario con Protocol Buffers sobre HTTP/2, y para nosotros pedir trabajo es llamar una función: `RequestJob`. Tenemos dos contratos: el del coordinador, con 8 funciones, y el de la base de datos, con otras 8.
>
> No todas las comunicaciones son iguales. *Los nodos piden trabajo (pull) de forma síncrona; el coordinador publica eventos al dashboard de forma asíncrona (push), y la base de datos hace persistente lo que guardan los nodos.* gRPC por sí solo es transitorio: si el otro lado no está, el mensaje se pierde. Por eso agregamos reintentos, una bandeja de salida y las bases de datos.
>
> Para detectar fallas usamos el patrón **heartbeat**: cada nodo avisa cada 2 segundos que sigue vivo; si faltan 3 avisos, lo damos por caído.

# 3. Arquitectura en tres computadoras — Jazmin (2 min)

**Mostrar:** el diagrama de componentes (sección 3.1).

> En la Mac de Johann corren el **coordinador**, que guarda la cola en su base SQLite; el **servicio de datos**, que es la base central; el **dashboard** y dos workers. En las laptops de Axel y mía corren solo workers, que se conectan por wifi a la IP de la Mac en los puertos 50051 y 50052.
>
> *La base de datos central es lo que permite trabajar entre computadoras:* las laptops descargan de ahí los datos de nuScenes, cada época se sube el checkpoint y al final se guarda el resultado. Así, si se cae una laptop, otra computadora continúa su trabajo desde donde iba.

**Mostrar:** el diagrama de estados (sección 3.6).

> Un trabajo pasa por cuatro estados: pendiente, corriendo, terminado o fallido. *"Reasignado" no es un estado: es cuando un trabajo corriendo regresa a pendiente para que otro nodo lo tome.*

# 4. Fase 1: Coordinador — Axel (3 min)

**Mostrar:** la tabla de patrones (sección 4.1).

> **Cola de trabajos.** Cuando alguien pide un grid search, el coordinador genera todas las combinaciones. El conjunto de referencia son 34 trabajos: 8 lineales, 18 MLP y 8 CNN. Cada cambio de estado es una transacción en SQLite, así que si el coordinador se cae no se pierde nada.
>
> **Idempotencia.** Cada trabajo tiene un `job_id` que es un hash de su modelo, su configuración, la versión de los datos y la semilla. *El mismo trabajo siempre tiene el mismo id*, así que si alguien lo manda dos veces no se entrena dos veces. Nos encontramos con un problema: `alpha=1` y `alpha=1.0` daban ids distintos. Lo resolvimos convirtiendo esos números antes de calcular el hash.
>
> **Heartbeat.** Cada nodo avisa cada 2 segundos que sigue vivo. Si falla 3 avisos seguidos, unos 6 segundos, lo marcamos como caído y sus trabajos regresan a la cola.
>
> **Timeout.** Cada modelo tiene su plazo: 120 segundos la lineal, 900 la MLP y 1 800 la CNN. Si se vence, el trabajo se reasigna.
>
> **Circuit breaker.** Si un nodo falla 3 veces seguidas, deja de recibir trabajo durante 60 segundos y luego se le da uno de prueba.
>
> **Caída del coordinador.** Al reiniciar lee su base de datos. Los nodos reciben "no te conozco", se vuelven a registrar solos y reenvían los resultados que tenían guardados.


# 5. Fase 2: Nodos y Docker — Jazmin (3 min)

**Mostrar:** el `docker-compose.yml` o la tabla de patrones.

> Cada nodo es un contenedor con una imagen de versiones fijas: Python 3.11, PyTorch 2.4.1 de CPU y scikit-learn 1.5.1. Tiene un límite de 2 CPU y 3 GB de memoria.
>
> **Consumidores competidores.** *El nodo pide trabajo cuando tiene espacio; el coordinador nunca le empuja.* Así el reparto se equilibra solo: en una corrida, los 4 nodos se repartieron 10, 9, 8 y 7 trabajos sin que nadie lo decidiera.
>
> **Bulkhead.** Un nodo corre a la vez hasta 4 lineales, 2 MLP o 1 CNN, con un máximo de 4 trabajos. Así una CNN no deja sin recursos al nodo. El dashboard también es un bulkhead: si se cae, el entrenamiento sigue.
>
> **Retry con backoff y jitter.** Si una llamada falla por algo pasajero, se reintenta esperando cada vez más, con un poco de azar, para que no reintenten todos los nodos al mismo tiempo. Si el resultado no se puede reportar, se guarda en una bandeja de salida y se reenvía después: *nunca se vuelve a entrenar solo para reportar.*
>
> **Ejecución aislada y checkpoints.** Cada trabajo corre en un proceso aparte, con su plazo. En cada época se guarda un checkpoint, en el disco y en la base central; si el nodo se cae, el siguiente nodo continúa desde ahí, aunque esté en otra computadora.
>
> **Escritura atómica.** El resultado se escribe en una carpeta temporal y al final se renombra. Renombrar es instantáneo, así que nadie ve un resultado a medias, y si dos nodos terminan el mismo trabajo, solo uno gana.


# 6. Fase 3: Datos y modelos — Johann (2 min)

**Mostrar:** la tabla de conteos por split (sección 7.2).

> Preparamos nuScenes mini una sola vez: 15 072 objetos en `objetos.csv` y 14 676 recortes de 64 × 64 en `recortes.npy`.
>
> *Partimos por escena y no al azar*, porque dos cuadros seguidos de una escena son casi la misma foto: si los repartiéramos al azar, el modelo vería en entrenamiento casi lo mismo que en prueba.
>
> La regresión lineal y la MLP predicen cuántos puntos de lidar tiene un objeto según su distancia, tamaño, visibilidad y grupo. La CNN clasifica el recorte en vehículo, peatón u otros. Los tres pipelines tienen la misma firma y usan semilla fija.


# 7. Resultados de tiempo y métricas — Johann (2 min)

**Mostrar:** la gráfica de tiempos (secciones 9.2 y 9.3).

> Medimos 3 veces cada configuración, todo en la misma sesión:
>
> - Sin distribuir: 1 036.8 segundos.
> - Con 1 nodo: 1 028.1 (0.8 % menos, prácticamente igual).
> - Con 2 nodos: 748.7 (27.8 % menos).
> - Con 4 nodos: 671.6, *una reducción del 35.2 %.*
>
> **Cálculo de la mejora.** La reducción es (1 036.8 − 671.6) / 1 036.8 × 100 = 35.2 %. La aceleración es 1 036.8 / 671.6 = 1.54 veces, y la eficiencia 1.54 / 4 = 0.39.
>
> No es 4 veces más rápido por dos razones: el 97 % del tiempo son las 8 CNN y cada nodo corre una a la vez, y los 4 nodos comparten los 8 núcleos de la misma laptop. Con la ley de Amdahl, una aceleración de 1.54 con 4 nodos equivale a que solo el 47 % del trabajo se pudo repartir. *Por eso ahora lo corremos en tres computadoras.*
>
> En métricas, *los 34 resultados del sistema distribuido fueron idénticos a la ejecución local, con diferencia cero*, y en ninguna corrida falló ni se reasignó un trabajo.

# 8. Demostración en vivo — los tres (11 min)

**Reparto:** Jazmin escribe los comandos en la terminal 2 de la Mac, Axel narra el log del coordinador (terminal 1) y Johann narra el dashboard. Axel y Jazmin tienen a la mano su laptop para la demo 1.

## Demo 1: se cae una computadora (4 min)

1. **Jazmin:**
   ```
   docker compose run --rm herramientas python scripts/enviar_referencia.py --esperar
   ```
2. **Johann:** *"En el dashboard ya se ven los 34 trabajos repartidos entre las tres computadoras."* Esperar a que una CNN de 64 px corra en la laptop de Axel y vaya en la época 3 o más.
3. **Axel**, en su laptop: `docker compose stop worker` (o apagar el wifi).
4. **Axel**, en unos 6 segundos: *"El coordinador dejó de recibir el heartbeat de mi laptop y marcó sus nodos como caídos. Sus trabajos regresaron a la cola."*
5. **Johann:** *"El carril de la laptop de Axel se raya en rojo, sube el contador de reasignados y la CNN aparece en otra computadora con intento 2."* En la computadora que la tomó (la Mac o la laptop de Jazmin), se muestra `docker compose logs worker | grep "traído de la base"`: *"Continuó desde la época donde iba, con el checkpoint que la laptop de Axel había subido a la base."*

Dejar que el lote siga corriendo.

## Demo 2: envío repetido (2 min)

1. **Jazmin:**
   ```
   docker compose run --rm herramientas python scripts/enviar_trabajo.py --veces 2
   ```
2. **Axel:** *"Mandamos el mismo trabajo dos veces y las dos devuelve el mismo `job_id`. El coordinador no lo encola otra vez, y al final dice intentos: 1. Se entrenó una sola vez."*

## Demo 3: caída del coordinador (2 min)

1. **Jazmin**, con trabajos todavía corriendo: `docker compose kill coordinator`
2. **Johann:** *"El dashboard dice coordinador desconectado, pero los nodos de las tres computadoras siguen entrenando."*
3. Unos 20 segundos después, **Jazmin:** `docker compose start coordinator`
4. **Axel:** *"Al volver leyó su estado de la base SQLite. Los nodos recibieron 'no te conozco', se registraron solos y reenviaron sus resultados. Los trabajos que seguían corriendo no se reasignan."*

## Demo 4: mostrar la base de datos (2 min)

1. **Jazmin:**
   ```
   docker compose run --rm herramientas python scripts/ver_bd.py --resultados
   ```
2. **Johann:** *"Esta es la base central, en la Mac. Aquí están los objetos y recortes de nuScenes, un checkpoint por trabajo, los resultados y qué nodo corre en qué computadora."*
3. **Jazmin**, una consulta SQL en vivo:
   ```
   docker compose exec datos python servicio_datos/sql.py "SELECT job_id, epoca, nodo FROM checkpoints"
   docker compose exec datos python servicio_datos/sql.py --bd coordinador "SELECT state, COUNT(*) AS trabajos, SUM(reassigned) AS reasignados FROM trabajos GROUP BY state"
   ```
4. **Johann:** *"La primera es la base central; la segunda es la del coordinador, con la cola. Las dos se abren en solo lectura."*

## Cierre de la demo (1 min)

Cuando termine el lote, **Jazmin**:
```
docker compose run --rm herramientas python scripts/enviar_referencia.py --estado
```
**Axel:** *"Los 34 de referencia terminados, más el trabajo de la demo 2, aunque tiramos una computadora y el coordinador. Y un solo resultado por trabajo."* Se comprueba con `docker compose run --rm herramientas python scripts/comparar_metricas.py --fuente bd`, que compara los resultados guardados en la base contra la ejecución local.

**Si sobra tiempo o lo piden: nodo lento.** Requiere reiniciar con un plazo corto (sección 8.3 del documento, demo 3), así que solo se hace si el profesor lo pide.

# 9. Experimentos y cierre (2 min)

**Johann** (1 min), mostrando la sección 9.6:

> Corrimos 5 experimentos propios por el sistema. Los resultados más interesantes:
>
> - Predecir el logaritmo de los puntos de lidar redujo el error de la MLP 52 %.
> - Una tercera capa en la CNN subió la exactitud de 0.69 a 0.74; voltear las imágenes no ayudó.
> - *Solo cambiar la semilla movió el error de la MLP un 24 %*, así que diferencias chicas entre configuraciones pueden ser suerte.
> - Y aprendimos algo de medir: la misma configuración tardó 671.6 segundos una noche y 560.5 al día siguiente. Por eso solo comparamos mediciones de la misma sesión.

**Axel** (1 min):

> En resumen: el sistema reparte los 34 trabajos entre nodos de tres computadoras, termina 35.2 % más rápido con 4 nodos, da exactamente las mismas métricas que la ejecución local y aguanta la caída de un nodo y del coordinador. Además ya corre en nuestras tres computadoras con una base de datos central. Lo que mejoraríamos: que el coordinador complete los valores por defecto de la configuración antes de calcular el `job_id`. Gracias.

# Preguntas probables y cómo responderlas

**¿Por qué SQLite y no un archivo JSON o Kafka?** (Axel) Con JSON hay que reescribir todo el archivo en cada cambio y es fácil corromperlo. SQLite da transacciones y viene con Python. Kafka sería otro servicio que levantar y que también puede caer; para 34 trabajos no hace falta.

**¿Qué pasa si dos nodos terminan el mismo trabajo?** (Jazmin) Los dos intentan renombrar su carpeta temporal a `/results/<job_id>` y solo uno lo logra. En el coordinador se acepta el primer resultado y el segundo recibe `accepted=false`.

**¿Qué pasa si se pierde la respuesta de RequestJob?** (Axel) El coordinador cree que el nodo tiene el trabajo, pero el nodo no lo menciona en su heartbeat. Después de dos latidos así, el trabajo es "huérfano" y regresa a la cola.

**¿Por qué con 1 nodo no gana nada?** (Johann) Un nodo tiene los mismos 2 CPU que la línea base. Corre varios trabajos a la vez, pero se reparten los mismos núcleos, y además se paga el arranque de los contenedores.

**¿Por qué no es 4 veces más rápido con 4 nodos?** (Johann) Las CNN son el 97 % del tiempo y cada nodo corre una a la vez. Además los 4 nodos comparten los 8 núcleos de la misma laptop, la mitad de ellos más lentos (núcleos de eficiencia del M3), y la MacBook Air no tiene ventilador.

**¿Cómo saben que las métricas son correctas?** (Johann) `comparar_metricas.py` comparó los 34 resultados del sistema contra la ejecución local: los 34 dentro de tolerancia, con diferencia cero. Además, las 3 repeticiones de la línea base dieron exactamente lo mismo.

**¿Por qué las métricas salen idénticas si corren en nodos distintos?** (Jazmin) Por la semilla fija, porque el barajado de cada época usa su propio generador con semilla, `num_workers=0` y el mismo número de hilos en todos lados.

**El enunciado pide que una CNN dure al menos un minuto. ¿Se cumple?** (Johann) Las de 64 px duran de 3 a 4 minutos. Las de 32 px duran entre 22 y 50 segundos en la línea base, pero dentro del sistema, compartiendo el nodo, todas duraron más de 100 segundos. El minuto se pide para que el arranque de los contenedores no se coma la ganancia, y eso no pasó: el lote dura más de 10 minutos y la reducción fue de 35.2 %.

**¿Por qué partieron por escena?** (Johann) Porque los cuadros seguidos de una escena son casi iguales; repartirlos al azar inflaría las métricas.

**¿Qué es el circuit breaker y cuándo se activa?** (Axel) Si un nodo falla 3 trabajos seguidos, deja de recibir trabajo 60 segundos y luego se le da uno de prueba. Protege los intentos de los trabajos de un nodo que está vivo pero defectuoso.

**¿Por qué el dashboard está en otro contenedor?** (Jazmin) Por bulkhead: si se cae o se satura, el entrenamiento sigue. Además, el coordinador le da a cada suscriptor una cola de máximo 1 000 eventos; si se llena, lo corta en vez de frenarse.

**¿LPT o FIFO? ¿Importó el orden de despacho?** (Axel) No. Medidas en la misma sesión dieron 560.5 contra 561.1 segundos. Las lineales y las MLP terminan en el primer minuto con cualquier orden; lo que decide el tiempo son las CNN.

**¿Encontraron alguna limitación?** (Axel) Sí: si la configuración se escribe con los valores por defecto explícitos, el `job_id` cambia aunque el entrenamiento sea el mismo. Lo vimos en el experimento E3. Se resolvería completando los valores por defecto antes de calcular el hash.

**¿Qué pasa si se cae una computadora completa?** (Jazmin) Si es una laptop, es igual que la caída de un nodo: sus trabajos se reasignan y continúan desde el checkpoint guardado en la base. Si es la Mac, se detiene todo porque ahí están el coordinador y la base; al volver basta con `docker compose up`: las dos bases están en volúmenes y no se pierde nada.

**¿Dónde está la base de datos?** (Johann) En la Mac, dentro de Docker, por eso no aparece en el zip: se crea sola al levantar el sistema. Son dos: la del coordinador (`/state/coordinador.db`, código en `coordinator/store.py`) y la central (`/bd/datos.db`, código en `servicio_datos/bd.py`). Se ven con `scripts/ver_bd.py` y con `servicio_datos/sql.py`.

**¿Qué es el middleware?** (Axel) La capa entre nuestro programa y la red. Usamos gRPC: escribimos el contrato en un `.proto`, se genera el código de cliente y servidor, los mensajes viajan en Protocol Buffers sobre HTTP/2 y nosotros solo llamamos funciones como `RequestJob(...)` con un plazo.

**¿Qué tipos de comunicación usan?** (Axel) Worker con coordinador: síncrona, petición-respuesta y *pull* (el nodo pide). Coordinador con dashboard: asíncrona, publicar-suscribir, *push* en *streaming*. Worker con la base: síncrona pero persistente, porque lo guardado queda aunque el nodo se apague. gRPC por sí solo es transitorio; lo compensamos con reintentos, el *outbox* y las bases.

**¿Qué es el heartbeat y por qué 6 segundos?** (Axel) Un aviso de "sigo vivo" cada 2 segundos. Toleramos 3 avisos perdidos para no declarar caído a un nodo por un retraso de red de un momento; así se detecta una caída en unos 6 segundos.

**¿Los entrenamientos usan la base?** (Johann) Sí, en cuatro momentos: al arrancar el nodo descarga de ahí los datos, antes de entrenar revisa si hay un checkpoint más nuevo, en cada época sube su checkpoint y al terminar guarda métricas y modelo. La base solo acepta un checkpoint de época mayor y un resultado por trabajo.
