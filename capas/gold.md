# Gold

Dos productos, los dos leen solo Silver. Ninguno entrena un modelo: el entregable es el modelo de datos que permite responder las preguntas.

Decidimos una estrella, no dos. `fact_flights` más cuatro dimensiones responden las tres preguntas con joins. La tabla de entrenamiento es otra tabla, plana, con una fila por vuelo de la población y la columna de partición. No es un segundo esquema estrella.

`gold/build_star.py` publica la estrella. `gold/build_training.py` publica la tabla plana. Los dos pueden correr en cualquier orden después de Silver: no se leen entre sí. Ninguno pide parámetros. Escriben en `delbo-paberolis-villanueva-de`. `resolve_batch_id` (`commons/batch.py`) pone el lote. `overwrite` (`commons/tables.py`) reemplaza cada tabla.

## La estrella

`build_star` lee vuelos, aerolíneas, aeropuertos, clima y feriados de Silver, arma las cuatro dimensiones y el hecho, y los escribe.

### El grano es el vuelo programado

Entran cancelados y desviados, como pide el enunciado. La demora de llegada y el indicador de 15 minutos quedan nulos cuando el vuelo no llegó. Así la tasa de la pregunta 1 se calcula sobre los que tienen llegada, sin sacar las filas de la tabla.

`_fact` copia `is_cancelled`, `is_diverted` y las demoras, y arma `is_departure_delayed_15` e `is_arrival_delayed_15`: nulos si la demora es nula, verdaderos si es mayor o igual a 15. `fact_flights` queda con 5.819.079 filas, las mismas que Silver.

### Las claves subrogadas no cambian entre corridas

`date_sk` es la cantidad de días desde la primera fecha más uno. Las otras salen de `row_number()` ordenado por la clave de negocio. Como ese orden no tiene empates, volver a correr deja las mismas claves.

`_dim_date` no usa una ventana: `date_sk` sale de `datediff` contra el mínimo de `flight_date`. Quedan 365 días de 2015. `_dim_airline` numera por `airline_code`: 14 aerolíneas. `_dim_airport` numera por `airport_code`. `_dim_weather` numera por las dos categorías. Spark avisa que mueve todo a una partición; en estas tablas son 14, 322 y 12 filas.

`flight_sk`, dentro de `_fact`, numera por la clave natural del vuelo: fecha, aerolínea, número, origen crudo, destino crudo y salida programada. Es la misma clave que Silver usa en los controles.

### Todo vuelo se puede joinear

Si el aeropuerto no se resolvió o el origen no tiene clima, la clave es `-1`, la fila "Sin dato". Los vuelos de octubre y los orígenes fuera del top 50 siguen en el análisis, sin una medición inventada. En la corrida, `weather_sk = -1` son 1.497.265 vuelos.

`_dim_airport` agrega esa fila con `union`: 322 aeropuertos más `-1`. `_dim_weather` hace lo mismo. `_fact` une cada vuelo con el clima del origen en `departure_local_time` y después con las cuatro dimensiones. Un join que no encuentra fila deja la clave en nulo; `coalesce` la pasa a `-1`.

### El clima de la dimensión es una categoría, no la medición

La pregunta 2 agrupa por condición, no por milímetro. Precipitación, en milímetros de la hora previa: sin precipitación (`<= 0`), leve (`< 2,5`), moderada (`< 7,6`), intensa. Esos cortes siguen la escala horaria del Servicio Meteorológico de EE.UU. Viento, en km/h: calmo (`< 12`), brisa (`< 29`), fuerte. Tres bandas fijas. Si no hay medición, la categoría es nula y el hecho termina en la fila "Sin dato".

`precipitation_category` y `wind_category` aplican esos cortes en Python. Están testeadas en `tests/test_gold_rules.py`. `precipitation_category_col` y `wind_category_col` son los mismos cortes como columnas, y son las que usan `_dim_weather` y `_fact`. La dimensión tiene una fila por combinación que aparece en los datos, más la fila `-1`: 13 filas.

### El feriado de la fecha es el nacional

`_dim_date` marca `is_federal_holiday` solo donde Silver dejó `is_federal`. Un feriado estatal no prende el flag. La dimensión queda lista para filtrar el calendario sin volver a `holidays`.

### No se pierde ningún vuelo

Al escribir el hecho, `build_star` compara el conteo con el de `silver.flights`. Si no coinciden, falla: la integridad incluye que no se pierda ningún vuelo, también los cancelados.

Después de cada `overwrite`, `comment_on` (`commons/tables.py`) ejecuta `COMMENT ON TABLE` y `ALTER COLUMN`. El overwrite no conserva el diccionario de Unity Catalog, así que hay que volver a cargarlo: qué es la columna y de dónde sale.

Las tres preguntas están en `gold/preguntas.sql` y usan solo la estrella:

1. Tasa de llegada demorada 15 minutos o más, por aerolínea y mes, sobre los vuelos que llegaron.
2. Demora promedio de salida según precipitación y viento, para los 10 orígenes con más vuelos.
3. Las 10 rutas con mayor demora promedio de llegada, entre las que tienen al menos 1.000 vuelos.

## La tabla de entrenamiento

`build_training` publica `ml_flight_delay_training`. No ajusta ningún modelo.

### La población es más chica que el hecho

Solo vuelos completados, con clima en el origen. Cancelados y desviados no tienen etiqueta de llegada. Un origen sin clima no tiene las predictoras de clima, y no se imputan.

`build_training` saca los cancelados y los desviados, une con `weather_hourly` por origen y `departure_local_time`, y se queda con las filas que encontraron clima. `_population_log` cuenta el embudo en ese orden: todos, cancelados, desviados que no estaban ya contados como cancelados, completados sin clima, y la población. Las cinco cifras suman los vuelos de Silver. En la corrida `20261209T220326Z`:

| Paso | Filas |
|---|---|
| Vuelos de Silver | 5.819.079 |
| Excluidos cancelados | 89.884 |
| Excluidos desviados | 15.187 |
| Excluidos sin clima | 1.469.966 |
| Población | 4.244.042 |

### Nada de lo que se sabe después de la salida entra como predictora

Quedan afuera la operación real, la cancelación, el desvío y las causas de demora. La etiqueta es la única columna que usa la demora de llegada de ese vuelo.

`_with_features` elige las columnas. La etiqueta es `arrival_delayed_15`. Las predictoras son mes, día de la semana, hora de salida, aerolínea, origen, destino, distancia, tiempo programado, feriado federal, las seis mediciones de clima en la hora de salida, y las dos tasas históricas. `flight_date` y `flight_number` viajan como metadato de la fila, no como predictoras.

El clima es reanálisis, no un pronóstico. El enunciado pide asumir un pronóstico perfecto en la hora de salida y declararlo. Las columnas se usan igual. Ese supuesto queda escrito en el comentario de la tabla, que carga `comment_on`. El diccionario dice, además, qué columna es predictora, cuál es etiqueta y cuál es metadato, y si se conoce antes de la salida.

### La tasa histórica mira días ya cerrados

Para cada aerolínea y cada origen, la tasa del día es la de los días anteriores, no la de ese día ni la de los posteriores. Si no hay historia, queda nula. No se rellena con un promedio: un nulo dice que todavía no hay vuelos completados, un promedio inventaría historia.

`_prior_rate` agrupa los vuelos completados por clave y fecha, y con una ventana `rowsBetween(unboundedPreceding, -1)` suma los días anteriores. El día corriente no entra. `prior_delay_rates` hace la misma cuenta sobre una lista, para el test: `[(10, 4), (10, 1)]` da `[None, 0.4]`. `_with_features` la pide dos veces, una por aerolínea y otra por origen.

### La partición es por fecha

Entrenamiento hasta el 31 de agosto de 2015, validación hasta el 31 de octubre, prueba noviembre y diciembre. Un corte aleatorio mezclaría el futuro en el entrenamiento.

`dataset_split` compara la fecha ISO con los dos cortes, inclusivos. Hasta `train_end` es `train`, hasta `valid_end` es `validation`, y el resto es `test`. Está testeada en `tests/test_gold_rules.py`. En el notebook los cortes son `2015-08-31` y `2015-10-31`. `_with_features` aplica la misma comparación como columna y la guarda en `dataset_split`.
