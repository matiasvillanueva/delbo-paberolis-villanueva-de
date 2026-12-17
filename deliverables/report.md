# Informe

Pipeline Medallion de vuelos domésticos de Estados Unidos en 2015. El producto responde dos preguntas: cuándo, dónde y con qué clima se retrasan los vuelos, y si un vuelo programado llegará con 15 minutos o más de retraso. No se entrena un modelo. El entregable es el dato que hace posibles las dos respuestas.

Catálogo: `delbo-paberolis-villanueva-de`. Esquemas: `bronze`, `silver`, `gold`.

Anexos en esta carpeta:

- `dictionary.md`: nombre, tipo, descripción, origen y momento de disponibilidad de cada columna Gold. Los comentarios de descripción ya están en Unity Catalog.
- `queries.md`: las tres consultas de puntualidad, ejecutadas, con su resultado.

## Fuentes

F1 es obligatoria. Son los tres CSV de Kaggle, 2015 Flight Delays and Cancellations, licencia CC0: `flights.csv` (5.819.079 filas), `airlines.csv` y `airports.csv`. Están en el volume `bronze.csv`.

F2 es obligatoria. Es el archivo histórico de Open-Meteo, reanálisis ERA5, resolución horaria y grilla de unos 25 km: una aproximación al clima de la zona del aeropuerto, no una medición de estación. Se pide solo para los 50 aeropuertos de origen con más vuelos que tienen coordenada. El resto de los vuelos sigue en el pipeline, sin clima.

Cita de uso no comercial: Zippenfenig, P. (2023). Open-Meteo.com Weather API. Zenodo. https://doi.org/10.5281/zenodo.7970649. Los datos de reanálisis son ERA5 del Copernicus Climate Change Service (Hersbach et al., ERA5 hourly data on single levels from 1940 to present, DOI 10.24381/cds.adbb2d47).

F3 es opcional y está incluida. Nager.Date publica los feriados públicos de Estados Unidos en 2015. El indicador nacional (`global`) entra a `dim_date.is_federal_holiday` y a la predictora `is_federal_holiday`. Un feriado de algunos estados no es feriado federal. Si es de tipo público, `dim_date` lo guarda aparte: `is_state_holiday` y la lista `state_holiday_states`. El mismo criterio marca `origin_state_holiday` en el vuelo cuyo aeropuerto de origen está en uno de esos estados, en `fact_flights` y como predictora. Mira solo el origen, donde ocurre la salida. Un feriado opcional, uno escolar o una conmemoración no lo prenden. Los vuelos de octubre quedan en falso, porque sin código IATA no hay estado contra el cual cruzar.

`precipitation` y `snowfall` son la suma de la hora anterior. Las columnas se llaman `precipitation_mm` y `snowfall_cm` y conservan ese significado. Correrlas una hora habría sido otra definición, y se descartó.

## Bronze

Copia fiel, para poder reprocesar si cambia una regla de limpieza. Los CSV se guardan como texto, con los nombres de origen. No se castea ni se corrige el código de aeropuerto. Octubre de 2015 trae origen y destino como id numérico (486.165 vuelos). Traducirlos se descartó: el mapa de ids del BTS no vino en las fuentes, y inventarlo no se puede auditar.

Cada corrida es un full load. El año está cerrado, así que un incremental con watermark no aporta y se descartó. El overwrite de Delta ocurre después de leer. Re-ejecutar no duplica filas. Si la carga falla, queda el snapshot anterior.

La trazabilidad está en `ingestion_log` (de dónde, cuándo, qué lote, cuántas filas, si falló) y en `ingestion_rejects` (la línea de CSV mal formada o el error de la llamada). Hay una llamada por aeropuerto: la API devuelve la serie horaria del rango, y pedir cada hora multiplicaría el costo sin bajarlo. El peso de 50 aeropuertos y un año, con la cota de 2023, queda cerca de 780 de las 10.000 llamadas diarias. Se espera entre llamadas y se reintenta el HTTP 429. Bronze guarda el JSON entero. Silver lo abre, lo pasa a hora de reloj y publica una fila por aeropuerto y hora. El vuelo de las 14:35 usa el clima de las 14:00. La precipitación de esa fila es el acumulado de la hora anterior, así que no se usa nada posterior a la salida. La hora y el minuto programados siguen en la tabla de vuelos. Se guarda la hora de reloj del aeropuerto, no la etiqueta de la API, porque `timezone=auto` no aplica el horario de verano.

## Silver

Visión de negocio de la que salen los dos productos Gold. Gold no lee Bronze.

No se tira ningún vuelo. Cancelados, desviados y octubre siguen en `flights`, porque el hecho pide el vuelo programado. La clave natural es fecha, aerolínea, número, origen crudo, destino crudo y salida programada. Sin el destino crudo, dos vuelos distintos comparten el resto. La hora 2400 del CSV se guarda como medianoche, para poder unir con el clima, que va de 0 a 23.

Los controles quedan en `quality_results` y no frenan la corrida. En el lote `20261211T180659Z`: clave nula, 0 filas; clave duplicada, 0 filas; aerolínea o aeropuerto sin correspondencia, 486.165 filas, todos los de octubre. Cortar el job por ese tercer control se descartó: es un dato de la fuente, y si frenara la carga Gold no se podría construir.

## Gold analítico

Una sola estrella. Una segunda estrella para la tabla de entrenamiento se descartó: `ml_flight_delay_training` es una tabla plana, con una fila por vuelo de la población.

`fact_flights` tiene el mismo grano que Silver: un vuelo programado, incluidos cancelados y desviados. Las medidas de puntualidad salen de la operación real. `is_arrival_delayed_15` queda nulo cuando el vuelo no llegó, así la tasa se calcula sobre los que llegaron sin sacar filas de la tabla.

Las claves subrogadas salen de la clave de negocio, ordenada, así una corrida nueva deja las mismas claves. Si el aeropuerto no se resolvió o el origen no tiene clima, la clave es `-1`, la fila "Sin dato". Imputar un clima o un aeropuerto se descartó. Sin clima quedan octubre y los orígenes fuera de los 50. En la corrida que unía a la hora exacta, `weather_sk = -1` eran 1.497.265 vuelos. Hay que volver a publicar el número.

El clima de la dimensión es una categoría, no el milímetro. Precipitación, escala horaria del Servicio Meteorológico de Estados Unidos: sin precipitación (`<= 0`), leve (`< 2,5 mm`), moderada (`< 7,6 mm`), intensa. Viento: calmo (`< 12 km/h`), brisa (`< 29 km/h`), fuerte. La dimensión tiene 13 filas: 12 combinaciones que aparecen, más la fila sin dato.

Al escribir el hecho, el conteo tiene que coincidir con `silver.flights`. Si no, la corrida falla. Ese es el control que sí detiene la ejecución: perder un vuelo rompe la integridad. Los controles de calidad de Silver no la detienen.

Las tres preguntas y su resultado están en `queries.md`. Usan solo la estrella.

## Gold de entrenamiento

Población: vuelos completados, con clima en el origen. Cancelados y desviados no tienen etiqueta. Un origen sin clima no tiene predictoras de clima, y no se imputan. Las cifras de abajo, y las de las particiones, son de la corrida que unía el clima a la hora exacta. Hay que volver a publicarlas.

| Paso | Filas | Motivo |
|---|---|---|
| Vuelos de Silver | 5.819.079 | Todos los vuelos conformados |
| Excluidos cancelados | 89.884 | No tienen llegada |
| Excluidos desviados | 15.187 | No llegan al destino programado |
| Excluidos sin clima | 1.469.966 | Completados cuyo origen no está entre los 50, o cuyo código es numérico. Cifra de la corrida a la hora exacta |
| Población | 4.244.042 | Una fila por vuelo en `ml_flight_delay_training` |

El momento de predicción es antes de la salida programada. Quedan afuera la operación real, la cancelación, el desvío y las causas de demora. La etiqueta `arrival_delayed_15` es la única columna que usa la demora de ese vuelo. El clima es reanálisis. Se declara el supuesto de pronóstico perfecto en el comentario de la tabla y en el diccionario.

Las tasas históricas miran días ya cerrados, por aerolínea y por origen. El día del vuelo no entra. Si no hay historia, la tasa queda nula. Rellenarla con un promedio se descartó: un nulo dice que todavía no hay vuelos completados.

La partición es por fecha. Entrenamiento hasta el 31 de agosto de 2015 (3.109.074 filas, tasa de demora 0,2077), validación hasta el 31 de octubre (375.333 filas, tasa 0,1327), prueba noviembre y diciembre (759.635 filas, tasa 0,1832). Un corte aleatorio se descartó porque mezclaría el futuro en el entrenamiento.

No se rebalancea. La clase minoritaria, la llegada demorada, es cerca de una de cada cinco filas, y la tasa no es la misma en las tres particiones. Sobremuestrear o recortar la clase mayoritaria cambiaría la población que la consigna define. Como no se entrena un modelo, no se aplica peso de clase. Quien entrene después puede ponderar sobre esta tabla sin rehacer el dato.

Los nulos que quedan son los de las tasas históricas en los primeros días de cada grupo. No se imputan.

El diccionario de cada columna, con tipo, origen y momento de disponibilidad, está en `dictionary.md` y, como comentario, en Unity Catalog.

## Orquestación

Un Job de Lakeflow Jobs ejecuta el código del repositorio conectado al workspace. Las tareas son notebooks.

| Orden | Tarea | Depende de | Paralelo con |
|---|---|---|---|
| 1 | `bronze/ingest_flights` | nada | nada |
| 2 | `bronze/ingest_weather` | vuelos | feriados |
| 2 | `bronze/ingest_holidays` | vuelos | clima |
| 3 | `silver/build_silver` | clima y feriados | nada |
| 4 | `gold/build_star` | Silver | la tabla de entrenamiento |
| 4 | `gold/build_training` | Silver | la estrella |

Clima y feriados no se leen entre sí, y las dos Gold tampoco. Correrlos en serie se descartó: alarga la corrida sin una dependencia de datos.

Parámetros del Job, para poder apuntar a otro catálogo de Bronze, otra carpeta de CSV y otro rango sin cambiar el código:

| Parámetro | Valor de esta entrega |
|---|---|
| `catalog` | `delbo-paberolis-villanueva-de` |
| `batch_id` | vacío: cada corrida genera el suyo |
| `volume_path` | `/Volumes/delbo-paberolis-villanueva-de/bronze/csv` |
| `start_date` | `2015-01-01` |
| `end_date` | `2015-12-31` |
| `top_n` | `50` |

Silver y Gold escriben en el mismo catálogo. Lo reciben por el parámetro `catalog` del Job, el mismo que Bronze. El rango de fechas recorta el clima y los feriados. No recorta el CSV: `ingest_flights` carga el archivo entero.

Cómputo: un job cluster de un nodo, no el cluster all-purpose. El clima corre en el driver, con llamadas HTTP, y un cluster interactivo quedaría encendido entre corridas. Serverless se descartó para esta carga porque la tarea larga es de red en el driver y el job cluster chico alcanza. Etiquetas de costo: `proyecto=tp-vuelos` y el nombre del grupo.

Cada tarea tiene un reintento y un timeout. Clima es la más larga, por las 50 llamadas y la espera entre ellas. Hay notificación por mail si falla.

El trigger de producción, con un año cerrado, es la llegada de un CSV nuevo al volume, no una agenda diaria. Una agenda diaria se descartó: volvería a pagar el full load sin dato nuevo. Para la entrega se configura un trigger y se lo deja pausado después de la demo.

Re-ejecutar es seguro porque cada tabla se reemplaza con overwrite. La reparación de una corrida fallida re-ejecuta solo la tarea caída y las que dependen de ella.

Qué detiene la ejecución: un archivo que falta, una API que falla después de los reintentos, y un hecho cuyo conteo no coincide con Silver. El control de aeropuertos de octubre no detiene nada.

Las capturas que la consigna pide del workspace, y que no salen del código, son el DAG del Job, el historial con una corrida fallida y su repair run, y una corrida completa con duración y costo estimado.
