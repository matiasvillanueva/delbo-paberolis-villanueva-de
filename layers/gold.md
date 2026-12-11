# Gold

Las dos preguntas del trabajo no se responden con las mismas filas. La analítica quiere todos los vuelos programados, también los que no llegaron, para ver cuándo y con qué clima se demoran. La predictiva quiere solo vuelos que tienen etiqueta y predictoras conocidas antes de salir. Por eso hay dos productos, y los dos leen Silver. Ninguno entrena un modelo: el entregable es el dato que hace posible cada respuesta.

Una segunda estrella para el entrenamiento se descartó. Las tres preguntas se responden con joins sobre `fact_flights` y cuatro dimensiones. La tabla de entrenamiento es plana porque un modelo no va a joinear: necesita una fila por vuelo, la etiqueta y la partición al lado. Partirla en dimensiones no agrega nada y escondería qué columna es predictora.

`gold/build_star.py` publica la estrella. `gold/build_training.py` publica la tabla plana. No se leen entre sí, así que pueden correr en cualquier orden después de Silver. Escriben en `delbo-paberolis-villanueva-de`. `resolve_batch_id` (`commons/batch.py`) pone el lote. `overwrite` (`commons/tables.py`) reemplaza cada tabla: un append duplicaría el hecho cada vez que se republica.

## La estrella

`build_star` lee vuelos, aerolíneas, aeropuertos, clima y feriados de Silver, arma las cuatro dimensiones y el hecho, y los escribe.

### Por qué el grano es el vuelo programado

El enunciado pide incluir cancelados y desviados. Si el hecho solo tuviera los que llegaron, la pregunta 1 no podría decir sobre qué población se calcula la tasa, y un mes con muchas cancelaciones se vería igual que un mes puntual. La demora de llegada y el indicador de 15 minutos quedan nulos cuando el vuelo no llegó. Así la tasa se calcula con `IS NOT NULL`, sin sacar filas de la tabla y sin tratar un cancelado como "no se demoró".

`_fact` copia `is_cancelled`, `is_diverted` y las demoras, y arma `is_departure_delayed_15` e `is_arrival_delayed_15`: nulos si la demora es nula, verdaderos si es mayor o igual a 15. El corte de 15 minutos es el de la pregunta, no un umbral elegido por el grupo. `fact_flights` queda con 5.819.079 filas, las mismas que Silver.

### Por qué las claves no cambian entre corridas

Una clave aleatoria o un `monotonically_increasing_id` cambiaría cada vez que se reescribe la estrella, y una consulta guardada o un dashboard quedarían apuntando a otro vuelo. `date_sk` es la cantidad de días desde la primera fecha más uno: con un año cerrado, el 1 de enero sigue siendo 1. Las otras salen de `row_number()` ordenado por la clave de negocio. El orden no tiene empates, así que otra corrida numera igual.

`_dim_date` no usa una ventana. `date_sk` sale de `datediff` contra el mínimo de `flight_date`, porque una ventana sobre 365 filas no aporta y el aviso de Spark de "una sola partición" no tiene costo en una tabla de este tamaño. Quedan 365 días de 2015. `_dim_airline` numera por `airline_code`: 14 aerolíneas. `_dim_airport` numera por `airport_code`. `_dim_weather` numera por las dos categorías. `flight_sk`, dentro de `_fact`, numera por la misma clave natural que Silver usa en los controles. Si Gold inventara otra clave, un vuelo que Silver considera único podría partirse o fusionarse.

### Por qué todo vuelo se puede joinear

La consigna pide integridad referencial: todo vuelo se vincula con cada dimensión. Un inner join contra el clima o contra el aeropuerto tiraría octubre y los orígenes fuera de los 50, y la estrella dejaría de tener el grano de Silver. Esos vuelos no tienen medición. Inventarla, con un promedio del aeropuerto o un cero, haría que la pregunta 2 contara un clima que no ocurrió. La clave queda en `-1`, la fila "Sin dato", y el vuelo sigue en el análisis. En la corrida, `weather_sk = -1` son 1.497.265 vuelos: octubre más los orígenes que no entraron en el top 50.

`_dim_airport` agrega esa fila con `union`: 322 aeropuertos más `-1`. `_dim_weather` hace lo mismo. `_fact` une cada vuelo con el clima del origen en `departure_local_time`. Esa hora no es la de salida. Es el inicio del bloque de 6 horas (00, 06, 12 o 18) que la contiene, porque Bronze solo guardó esas marcas y unir contra la hora exacta dejaría sin clima a casi todos los vuelos que sí tienen bloque. Después une con las cuatro dimensiones. Un join que no encuentra fila deja la clave en nulo. `coalesce` la pasa a `-1`, porque un nulo en una clave no se puede joinear y rompería la integridad que el enunciado pide.

### Por qué el clima de la dimensión es una categoría

La pregunta 2 agrupa por condición de precipitación y de viento, no por milímetro. Guardar el real en la dimensión produciría una fila por cada valor distinto y la consulta dejaría de ser un group by de cuatro bandas. Precipitación, en milímetros de la hora previa a la marca: sin precipitación (`<= 0`), leve (`< 2,5`), moderada (`< 7,6`), intensa. Esos cortes son la escala horaria del Servicio Meteorológico de Estados Unidos. Inventar otros haría que "leve" no signifique lo mismo que en la fuente que se cita. Viento, en km/h: calmo (`< 12`), brisa (`< 29`), fuerte. Son tres bandas fijas, no percentiles calculados sobre esta corrida: un percentil cambiaría cuando cambie el top 50 y la categoría de un mismo vuelo no sería estable. Si no hay medición, la categoría es nula y el hecho termina en la fila "Sin dato", por la misma razón que el aeropuerto de octubre.

`precipitation_category` y `wind_category` aplican esos cortes en Python y están en `tests/test_gold_rules.py`. `precipitation_category_col` y `wind_category_col` son los mismos cortes como columnas, las que usan `_dim_weather` y `_fact`. Tener las dos evita que el test y el hecho discrepen en el borde, por ejemplo en 2,5 mm. La dimensión tiene una fila por combinación que aparece en los datos, más la fila `-1`: 13 filas. No se generan las combinaciones que no ocurrieron, porque una fila vacía no responde ninguna pregunta y parece un clima observado.

### Por qué el feriado de la fecha es solo el nacional

`_dim_date` marca `is_federal_holiday` donde Silver dejó `is_federal`. Un feriado de un estado prendido en el calendario nacional haría que la pregunta por día festivo mezcle vuelos de otros estados. La dimensión queda lista para filtrar sin volver a `holidays`.

### Por qué se cuenta el hecho contra Silver

Un join mal escrito puede perder vuelos y la estrella seguir viéndose razonable. Al escribir, `build_star` compara el conteo con `silver.flights`. Si no coinciden, falla. Es el control que sí detiene la corrida: perder un vuelo, también un cancelado, rompe el grano que el enunciado pidió. Los controles de octubre en Silver no detienen nada, porque ese mes tiene que llegar hasta acá.

Después de cada `overwrite`, `comment_on` (`commons/tables.py`) ejecuta `COMMENT ON TABLE` y `ALTER COLUMN`. El replace de Delta no conserva los comentarios. Sin volver a cargarlos, el diccionario de Unity Catalog quedaría vacío justo después de publicar.

Las tres preguntas están en `gold/queries.sql` y usan solo la estrella. Si una necesitara Silver, el modelo no alcanzaría para lo que el enunciado pide.

1. Tasa de llegada demorada 15 minutos o más, por aerolínea y mes, sobre los vuelos que llegaron.
2. Demora promedio de salida según precipitación y viento, para los 10 orígenes con más vuelos.
3. Las 10 rutas con mayor demora promedio de llegada, entre las que tienen al menos 1.000 vuelos.

## La tabla de entrenamiento

`build_training` publica `ml_flight_delay_training`. No ajusta ningún modelo. El enunciado lo deja opcional y el producto pedido es la tabla.

### Por qué la población es más chica que el hecho

La etiqueta es "la llegada se demoró 15 minutos o más". Un cancelado no llegó. Un desviado no llegó al destino programado. Ponerles etiqueta 0 los contaría como puntuales. Sacarlos es lo que el enunciado llama vuelos completados. Un origen sin clima no tiene las predictoras de clima. Imputarlas con un promedio le enseñaría al modelo un clima que no se midió, y el supuesto de pronóstico perfecto dejaría de ser declarable. Esos vuelos salen de la población. En la estrella siguen, con la fila "Sin dato", porque allá la pregunta es otra.

`build_training` saca cancelados y desviados, une con `weather_hourly` por origen y `departure_local_time` (el bloque de 6 horas) y se queda con las filas que encontraron clima. `_population_log` cuenta el embudo en ese orden: todos, cancelados, desviados que no estaban ya contados como cancelados, completados sin clima, y la población. El orden importa para que las cinco cifras sumen los vuelos de Silver y no se cuente dos veces un vuelo cancelado y desviado. En la corrida `20261209T220326Z`:

| Paso | Filas |
|---|---|
| Vuelos de Silver | 5.819.079 |
| Excluidos cancelados | 89.884 |
| Excluidos desviados | 15.187 |
| Excluidos sin clima | 1.469.966 |
| Población | 4.244.042 |

Esa corrida unía el clima a la hora exacta de salida. Con el bloque de 6 horas el embudo hay que volver a publicarlo: cambian los excluidos sin clima.

### Por qué esas variables y no otras

El momento de predicción es antes de la salida programada. La operación real, la cancelación, el desvío y las causas de demora se conocen después. Meterlas, o una variable calculada con ellas, filtra la respuesta: el modelo vería que el vuelo ya se canceló para predecir si llegó tarde. `_with_features` no las copia. La etiqueta `arrival_delayed_15` es la única columna que usa la demora de llegada de ese vuelo.

Las predictoras cubren lo que el enunciado pide y se conoce antes de salir: calendario (mes, día de la semana, feriado federal), ruta y programación (aerolínea, origen, destino, hora, duración, distancia), clima del bloque de 6 horas en el origen, y dos tasas históricas. `flight_date` y `flight_number` viajan como metadato. Identifican la fila para auditarla, pero no se ofrecen como predictoras: el número de vuelo memoriza una ruta y la fecha es el eje con el que se parte el dataset.

El clima es reanálisis ERA5, no el pronóstico que habría habido esa mañana. El enunciado pide asumir un pronóstico perfecto y declararlo. Las columnas se usan igual, con ese supuesto en el comentario de la tabla, que carga `comment_on`. Callar el supuesto haría pasar un reanálisis por una variable disponible en la operación.

### Por qué la tasa no mira el día del vuelo

Para cada aerolínea y cada origen, la tasa del día es la de los días anteriores. Si entrara el propio día, la etiqueta de ese vuelo ayudaría a predecir la etiqueta de ese vuelo. Si entraran los días posteriores, el entrenamiento vería el futuro. Cuando todavía no hay historia, la tasa queda nula. Rellenarla con el promedio global inventaría vuelos que esa aerolínea todavía no operó y achicaría la diferencia entre quien recién empieza y quien ya tiene un mes de demoras. `prior_delay_rates` hace la cuenta sobre una lista, para el test: `[(10, 4), (10, 1)]` da `[None, 0.4]`. El segundo día solo ve el primero. `_prior_rate` es la misma regla en Spark, con una ventana `rowsBetween(unboundedPreceding, -1)`. El `-1` deja afuera la fila actual. `_with_features` la pide dos veces, una por aerolínea y otra por origen, porque una sola tasa mezclaría un problema de la compañía con un problema del aeropuerto.

### Por qué el corte es por fecha, y por qué esas fechas

Un corte aleatorio pondría vuelos de diciembre en el entrenamiento y vuelos de marzo en la prueba. El modelo vería el futuro de la misma temporada que dice estar prediciendo. `dataset_split` compara la fecha ISO con dos cortes inclusivos. Hasta `train_end` es `train`, hasta `valid_end` es `validation`, y el resto es `test`. Está en `tests/test_gold_rules.py`. En el notebook los cortes son `2015-08-31` y `2015-10-31`: ocho meses para que las tasas históricas tengan pasado, septiembre y octubre para validar, noviembre y diciembre como futuro que el entrenamiento no vio. `_with_features` aplica la misma comparación y la guarda en `dataset_split`.

### Por qué no se toca el desbalance ni se imputan los nulos

En la corrida publicada la llegada demorada es cerca de una de cada cinco filas, y la tasa no es la misma en las tres particiones: 0,2077 en entrenamiento, 0,1327 en validación y 0,1832 en prueba. Sobremuestrear la clase minoritaria o recortar la mayoritaria cambiaría la población que el enunciado define y haría que la validación ya no mida la tasa real del mes. No se rebalancea y no se pone un peso de clase, porque esta tabla no entrena. Quien entrene después puede ponderar sin volver a armar el dato.

Los nulos que quedan dentro de la población son las tasas históricas de los primeros días de cada aerolínea y cada origen. No se imputan, por la razón de arriba. El clima no tiene nulos en esta tabla: quien no tenía medición no entró.
