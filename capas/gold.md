# Gold

Dos productos, los dos leen solo Silver. Ninguno entrena un modelo: el entregable es el modelo de datos que permite responder las preguntas.

## Estrella

`gold/build_star` publica:

- `fact_flights`: un vuelo programado, incluidos cancelados y desviados. Medidas de demora, duración y distancia, e indicadores de puntualidad. `is_arrival_delayed_15` queda nulo cuando el vuelo no llegó.
- `dim_date`, `dim_airline`, `dim_airport`, `dim_weather`.

Todo vuelo tiene clave a las cuatro dimensiones. Si el aeropuerto no se pudo resolver o el origen no tiene clima, la clave es `-1`, la fila "Sin dato". Así los vuelos de octubre y los orígenes fuera del top 50 siguen en el análisis, sin una medición de clima inventada.

El clima de la dimensión es la categoría de precipitación y de viento en la hora de salida. Precipitación: sin precipitación, leve (menos de 2,5 mm), moderada (menos de 7,6 mm), intensa. Viento: calmo (menos de 12 km/h), brisa (menos de 29 km/h), fuerte. La precipitación es el acumulado de la hora previa.

Las tres preguntas están en `gold/preguntas.sql` y usan solo la estrella:

1. Tasa de llegada demorada 15 minutos o más, por aerolínea y mes, sobre los vuelos que llegaron.
2. Demora promedio de salida según precipitación y viento, para los 10 orígenes con más vuelos.
3. Las 10 rutas con mayor demora promedio de llegada, entre las que tienen al menos 1.000 vuelos.

## Tabla de entrenamiento

`gold/build_training` publica `ml_flight_delay_training`, el dataset que haría posible predecir la demora. No ajusta ningún modelo.

La población son los vuelos completados con clima en el origen. `ml_population_log` cuenta los que quedan afuera: cancelados, desviados y orígenes sin clima.

La etiqueta es la llegada demorada 15 minutos o más. Las predictoras son de calendario, ruta, programación, clima en la hora de salida y la tasa de demora de la aerolínea y del origen en días anteriores. Esa tasa no mira el día del vuelo. La operación real, el estado final y las causas no entran como predictoras.

La columna `dataset_split` parte por fecha: entrenamiento hasta el 31 de agosto, validación hasta el 31 de octubre y prueba noviembre y diciembre.

El diccionario de cada columna está cargado como comentario de Unity Catalog: nombre, qué es, de dónde sale y si se conoce antes de la salida.
