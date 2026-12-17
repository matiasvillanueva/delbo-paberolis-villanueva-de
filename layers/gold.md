# Gold

Hay dos preguntas y no se responden con las mismas filas. La analítica quiere todos los vuelos programados, también los que no llegaron, para ver cuándo y con qué clima se demoran. La predictiva quiere solo vuelos que tienen etiqueta y predictoras conocidas antes de salir. Por eso hay dos productos. Los dos leen Silver. Ninguno entrena un modelo: el entregable es el dato que hace posible cada respuesta.

`gold/build_star.py` publica la estrella. `gold/build_training.py` publica la tabla plana. No se leen entre sí y pueden correr en cualquier orden después de Silver. Escriben en `delbo-paberolis-villanueva-de`. `overwrite` reemplaza cada tabla: un append duplicaría el hecho cada vez que se republica.

Una segunda estrella para el entrenamiento se descartó. Las tres preguntas se responden con joins sobre `fact_flights` y las dimensiones. La tabla de entrenamiento es plana porque un modelo no va a joinear: necesita una fila por vuelo, la etiqueta y la partición al lado.

## La estrella

Una estrella es una tabla de hechos flaca y varias tablas de descripción. El hecho es un vuelo. Las dimensiones dicen qué día fue, qué aerolínea, qué aeropuerto y qué clima había. La consulta une por una clave numérica, sin volver a Silver.

El ejemplo de Silver era `DL` `1100`, de `ATL` a `JFK`, el 14 de julio de 2015 a las 14:35, con 7 minutos de demora de salida. En `fact_flights` esa fila no repite el nombre de la aerolínea ni los milímetros de lluvia. Guarda claves:

```text
flight_date                 2015-07-14
airline_code                DL
origin_airport_code         ATL
destination_airport_code    JFK
scheduled_departure_hour    14
departure_delay_minutes     7
is_departure_delayed_15     false
is_arrival_delayed_15       false
is_cancelled                false
date_sk                     195
airline_sk                  ...
origin_airport_sk           ...
destination_airport_sk      ...
weather_sk                  ...
```

`date_sk` 195 es el lugar del 14 de julio en el año: el 1 de enero es 1. `dim_date` de esa clave dice el mes, el día de la semana, si ese día es feriado federal y, si es feriado público de algún estado, cuáles. `dim_airline` traduce `airline_sk` a `Delta Air Lines Inc.`. `dim_airport` traduce el origen a Atlanta. `dim_weather` no guarda 0,0 mm: guarda la banda, por ejemplo `sin_precipitacion` y `brisa`.

### El hecho tiene que incluir al que no llegó

El enunciado pide cancelados y desviados. Si el hecho solo tuviera los que llegaron, la pregunta 1 no podría decir sobre qué población se calcula la tasa. Un mes con muchas cancelaciones se vería igual que un mes puntual.

El grano es el vuelo programado, el mismo que Silver. `fact_flights` queda con 5.819.079 filas. `_fact` copia `is_cancelled`, `is_diverted` y las demoras, y arma `is_departure_delayed_15` e `is_arrival_delayed_15`: nulos si la demora es nula, verdaderos si es mayor o igual a 15. El corte de 15 minutos es el de la pregunta. La tasa se calcula con `IS NOT NULL`, sin sacar filas y sin tratar un cancelado como puntual.

### La clave no puede cambiar de corrida en corrida

Una clave aleatoria o un `monotonically_increasing_id` cambia cada vez que se reescribe la estrella. Una consulta guardada quedaría apuntando a otro vuelo.

`date_sk` es la cantidad de días desde la primera fecha más uno. Con un año cerrado, el 1 de enero sigue siendo 1 y el 14 de julio sigue siendo 195. Las otras salen de `row_number()` ordenado por la clave de negocio. `flight_sk` usa la misma clave natural que Silver usa en los controles. Quedan 365 días, 14 aerolíneas y 322 aeropuertos más la fila sin dato. El orden de esa clave no tiene empates, así que otra corrida numera igual.

### Octubre y los orígenes fuera de los 50 tienen que seguir en el hecho

La consigna pide que todo vuelo se pueda unir con cada dimensión. Octubre no tiene código IATA, así que no tiene aeropuerto ni clima. Los orígenes que no entraron en los 50 tampoco tienen clima. Un inner join los tiraría. Inventar un clima, con un promedio o un cero, haría que la pregunta 2 contara un clima que no ocurrió.

La clave queda en `-1`, la fila "Sin dato", y el vuelo sigue en el análisis. `_dim_airport` agrega esa fila: 322 aeropuertos más `-1`. `_dim_weather` hace lo mismo. El vuelo de octubre, el de `origin_airport_raw` `10397`, queda con `origin_airport_sk` `-1` y `weather_sk` `-1`. `_fact` une cada vuelo con el clima del origen en `departure_local_time`. Un join que no encuentra fila deja la clave en nulo y `coalesce` la pasa a `-1`.

En una corrida anterior, `weather_sk = -1` eran 1.497.265 vuelos. Hay que volver a publicar el número. La fila "Sin dato" se puede filtrar en la consulta y no se confunde con un clima observado.

### La pregunta 2 pide bandas, no milímetros

La pregunta agrupa por condición de precipitación y de viento. Guardar el valor real en la dimensión produciría una fila por cada número distinto. El `0.0` mm del ejemplo y un `0.2` serían dos climas, y la pregunta pide una condición.

Precipitación, en milímetros de la hora previa a la marca: sin precipitación (`<= 0`), leve (`< 2,5`), moderada (`< 7,6`), intensa. Esos cortes son la escala horaria del Servicio Meteorológico de Estados Unidos. Viento, en km/h: calmo (`< 12`), brisa (`< 29`), fuerte. El viento de 15,3 km/h del ejemplo cae en brisa. Si no hay medición, la categoría es nula y el hecho termina en la fila "Sin dato". `precipitation_category` y `wind_category` están en `tests/test_gold_rules.py`.

La dimensión tiene una fila por combinación que aparece, más la fila `-1`. En la corrida publicada son 13 filas. "Leve" significa lo mismo que en la escala que se cita. Un percentil calculado sobre esta corrida cambiaría cuando cambie el conjunto de aeropuertos. Una combinación que no ocurrió no entra: parecería un clima observado.

### El feriado de un estado no prende el calendario nacional

Nager.Date publica juntos el feriado federal y el de un estado. En Silver, el 1 de enero tiene `is_federal` verdadero y un feriado estatal lo tiene en falso. Prender los dos en `is_federal_holiday` haría que un feriado de un estado se vea como feriado de Estados Unidos.

`_dim_date` marca `is_federal_holiday` donde Silver dejó `is_federal`. El feriado público estatal entra en la misma dimensión, en otras columnas: `is_state_holiday` es verdadero si ese día lo es en al menos un estado, y `state_holiday_states` lista esos estados (`NC`, el formato de `airports.state`). El 3 de abril, Good Friday, queda con el flag en verdadero y los diez estados donde rige. Georgia no está en esa lista: para un vuelo que sale de Atlanta el día no es feriado estatal. Un feriado opcional, uno escolar o una conmemoración no entran. La dimensión se puede filtrar sin volver a `holidays`.

El hecho sigue marcando el vuelo. `origin_state_holiday` depende del día y del estado del aeropuerto de origen, y `dim_date` tiene una fila por día. `_fact` copia ese flag de Silver, que ya cruzó el origen. Solo mira el origen, donde ocurre la salida, y solo cuenta el tipo `Public` de Nager.Date. Octubre queda en falso, igual que en Silver.

### Perder un vuelo tiene que frenar la corrida

Un join mal escrito puede perder vuelos y la estrella seguir viéndose razonable. El control de octubre en Silver no frena, porque ese mes tiene que llegar hasta acá. Perderlo en Gold sí rompe el grano.

Al escribir, `build_star` compara el conteo con `silver.flights`. Si no coinciden, falla. Después de cada `overwrite`, `comment_on` vuelve a cargar el comentario de la tabla y el de cada columna. El replace de Delta no conserva los comentarios. Sin volver a cargarlos, el diccionario de Unity Catalog quedaría vacío justo después de publicar.

Las tres preguntas están en `gold/queries.sql` y usan solo la estrella.

1. Tasa de llegada demorada 15 minutos o más, por aerolínea y mes, sobre los vuelos que llegaron.
2. Demora promedio de salida según precipitación y viento, para los 10 orígenes con más vuelos.
3. Las 10 rutas con mayor demora promedio de llegada, entre las que tienen al menos 1.000 vuelos.

## La tabla de entrenamiento

`build_training` publica `ml_flight_delay_training`. No ajusta ningún modelo. El enunciado lo deja opcional y el producto pedido es la tabla.

El mismo vuelo, si llegó y tiene clima, es una fila plana. Ya no hay claves de dimensión: la aerolínea, los aeropuertos y el clima viajan al lado de la etiqueta.

```text
flight_date                 2015-07-14
airline_code                DL
origin_airport_code         ATL
destination_airport_code    JFK
month                       7
day_of_week                 2
scheduled_departure_hour    14
scheduled_time_minutes      140
distance_miles              760
precipitation_mm            0.0
wind_speed_kmh              15.3
arrival_delayed_15          false
dataset_split               train
```

`arrival_delayed_15` es la etiqueta: la llegada se demoró 15 minutos o más. `dataset_split` dice si la fila es entrenamiento, validación o prueba. `flight_number` viaja como metadato, para auditar la fila, y no se usa como predictora.

### Cancelados, desviados y octubre no tienen qué predecir

La etiqueta es "la llegada se demoró 15 minutos o más". Un cancelado no llegó. Un desviado no llegó al destino programado. Ponerles 0 los contaría como puntuales. Octubre no tiene clima, porque el origen es un id numérico. Un origen fuera de los 50 tampoco tiene clima. Imputar ese clima con un promedio le enseñaría al modelo una medición que no existe.

Salen de la población los cancelados, los desviados y los completados que no encontraron clima en el origen a la hora de salida en punto. En la estrella siguen, con la fila "Sin dato". `_population_log` cuenta el embudo en ese orden: todos, cancelados, desviados que no estaban ya contados como cancelados, completados sin clima, y la población. El orden hace que las cinco cifras sumen los vuelos de Silver.

En la corrida `20261209T220326Z`, que unía el clima a la hora exacta de salida:

| Paso | Filas |
|---|---|
| Vuelos de Silver | 5.819.079 |
| Excluidos cancelados | 89.884 |
| Excluidos desviados | 15.187 |
| Excluidos sin clima | 1.469.966 |
| Población | 4.244.042 |

Esa corrida es anterior al cruce por hora de salida en punto. El embudo hay que volver a publicarlo. Octubre entra en "sin clima". La población es la que define el enunciado: vuelos completados, con clima en el origen. La estrella responde otra pregunta y por eso los conserva.

### Nada de lo que se sabe después de salir puede ser predictora

El momento de predicción es antes de la salida programada. La operación real, la cancelación, el desvío y las causas de demora se conocen después. Meterlas filtra la respuesta: el modelo vería que el vuelo ya se canceló para predecir si llegó tarde. El clima que tenemos es reanálisis ERA5, no el pronóstico de esa mañana.

`_with_features` no copia esas columnas. La etiqueta `arrival_delayed_15` es la única que usa la demora de llegada de ese vuelo. Las predictoras son calendario (mes, día de la semana, feriado federal, feriado público estatal en el origen), ruta y programación (aerolínea, origen, destino, hora, duración, distancia), clima de la hora de salida en punto en el origen, y dos tasas históricas. El supuesto de pronóstico perfecto está en el comentario de la tabla. El número de vuelo memoriza una ruta y la fecha es el eje con el que se parte el dataset.

### La tasa de hoy no puede ver los vuelos de hoy

Si la tasa histórica del día incluyera los vuelos de ese mismo día, la etiqueta ayudaría a predecir la etiqueta. Si incluyera los días posteriores, el entrenamiento vería el futuro.

Para cada aerolínea y cada origen, la tasa del día es la de los días anteriores. Cuando todavía no hay historia, queda nula. `prior_delay_rates` hace la cuenta sobre una lista, para el test: `[(10, 4), (10, 1)]` da `[None, 0.4]`. El primer día no tiene pasado. El segundo día, 4 demoras de 10 vuelos anteriores dan 0,4. `_prior_rate` es la misma regla en Spark, con una ventana que deja afuera la fila actual. Se calcula dos veces, una por aerolínea y otra por origen. Una sola tasa mezclaría un problema de la compañía con un problema del aeropuerto. Rellenar el nulo con el promedio global inventaría vuelos que esa aerolínea todavía no operó.

### El corte es por fecha

Un corte aleatorio pondría vuelos de diciembre en el entrenamiento y vuelos de marzo en la prueba. El modelo vería el futuro de la misma temporada que dice estar prediciendo.

`dataset_split` compara la fecha con dos cortes inclusivos. Hasta el 31 de agosto de 2015 es entrenamiento, hasta el 31 de octubre es validación, y noviembre y diciembre son prueba. El 14 de julio cae en `train`. Está en `tests/test_gold_rules.py`. Ocho meses dejan pasado para las tasas históricas. Septiembre y octubre validan. Noviembre y diciembre son un futuro que el entrenamiento no vio. Octubre cae en validación, pero sus vuelos no entran a la población: no tienen clima. El corte sigue siendo por fecha para los vuelos que sí entran.

### No se rebalancea y no se imputa

En la corrida publicada la llegada demorada es cerca de una de cada cinco filas, y la tasa no es la misma en las tres particiones: 0,2077 en entrenamiento, 0,1327 en validación y 0,1832 en prueba. Esas tasas hay que volver a publicarlas con el cruce por hora en punto.

No se sobremuestrea, no se recorta la clase mayoritaria y no se pone un peso de clase. Los nulos que quedan dentro de la población son las tasas históricas de los primeros días de cada aerolínea y cada origen. No se imputan. El clima no tiene nulos en esta tabla: quien no tenía medición no entró. Esta tabla no entrena. Cambiar la población haría que la validación ya no mida la tasa real del mes. Quien entrene después puede ponderar sin volver a armar el dato.
