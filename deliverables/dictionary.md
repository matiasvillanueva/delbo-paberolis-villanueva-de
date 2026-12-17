# Diccionario de datos

Anexo del informe. Cubre las tablas Gold. El tipo es el del esquema en Unity Catalog. La descripción ya está cargada como comentario de columna, salvo `_batch_id` y `_ingested_at`, que son de la corrida y no tienen comentario.

El momento de disponibilidad dice si el dato se conoce antes de la salida programada. Esa es la regla de la tabla de entrenamiento: una predictora no puede mirar la operación real, el estado final ni las causas de demora.

## fact_flights

Un vuelo programado de 2015, incluidos cancelados y desviados. 5.819.079 filas.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| flight_sk | int | Clave subrogada. Numera la clave natural del vuelo. | Gold, a partir de Silver | Al construir la estrella. La clave natural se conoce antes de salir. |
| date_sk | int | Clave de `dim_date`. | Gold | Al construir la estrella. La fecha se conoce antes de salir. |
| airline_sk | int | Clave de `dim_airline`. | Gold | Al construir la estrella. La aerolínea se conoce antes de salir. |
| origin_airport_sk | int | Clave de `dim_airport` para el origen. `-1` si el CSV no trae un IATA resoluble. | Gold | Al construir la estrella. El origen se conoce antes de salir. |
| destination_airport_sk | int | Clave de `dim_airport` para el destino. `-1` si el CSV no trae un IATA resoluble. | Gold | Al construir la estrella. El destino se conoce antes de salir. |
| weather_sk | int | Clave de `dim_weather`, el clima en el origen en la hora de salida en punto (14:35 usa las 14:00). `-1` si ese origen no tiene clima. | Gold, desde Open-Meteo vía Silver | La categoría se arma en Gold. El clima de reanálisis no es un pronóstico: se usa como si el pronóstico de esa hora fuera perfecto. |
| origin_state_holiday | boolean | El estado del aeropuerto de origen tiene un feriado público estatal ese día. Falso si el origen no tiene estado, como en octubre. | Nager.Date, `counties` de los feriados con `global` falso y tipo `Public`, cruzado en Silver con `airports.csv`, `STATE` | Antes de salir. Es un dato del calendario del estado de origen. |
| departure_delay_minutes | int | Demora de salida en minutos. Negativa si salió antes. Nula si el vuelo no salió. | `flights.csv`, columna `DEPARTURE_DELAY` | Después de la salida. No es predictora. |
| arrival_delay_minutes | int | Demora de llegada en minutos. Nula si el vuelo se canceló o se desvió. | `flights.csv`, columna `ARRIVAL_DELAY` | Al llegar. No es predictora. |
| scheduled_time_minutes | int | Duración programada, en minutos. | `flights.csv`, columna `SCHEDULED_TIME` | Antes de salir. |
| distance_miles | int | Distancia programada, en millas. | `flights.csv`, columna `DISTANCE` | Antes de salir. |
| is_cancelled | boolean | El vuelo se canceló. | `flights.csv`, columna `CANCELLED` | Al cierre del vuelo. No se conoce antes de salir. |
| is_diverted | boolean | El vuelo se desvió. | `flights.csv`, columna `DIVERTED` | Al cierre del vuelo. No se conoce antes de salir. |
| is_departure_delayed_15 | boolean | La salida se demoró 15 minutos o más. Nulo si no hay demora de salida. | Derivada de `departure_delay_minutes` | Después de la salida. |
| is_arrival_delayed_15 | boolean | La llegada se demoró 15 minutos o más. Nulo si el vuelo no llegó al destino. | Derivada de `arrival_delay_minutes` | Al llegar. Es la medida de la pregunta 1. |

## dim_date

Un día de 2015. 365 filas. `is_federal_holiday` sale de los feriados nacionales de Nager.Date. `is_state_holiday` y `state_holiday_states` salen de los feriados públicos de uno o más estados.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| date_sk | int | Clave subrogada. Es el número de día desde la primera fecha, empezando en 1. | Gold | Al construir la estrella. |
| flight_date | date | Fecha del calendario. | `flights.csv`, año, mes y día | Antes de salir. |
| year | int | Año. | `flights.csv`, `YEAR` | Antes de salir. |
| month | int | Mes, de 1 a 12. | `flights.csv`, `MONTH` | Antes de salir. |
| day | int | Día del mes. | `flights.csv`, `DAY` | Antes de salir. |
| day_of_week | int | Día de la semana tal como viene en el CSV: 1 es lunes y 7 es domingo. | `flights.csv`, `DAY_OF_WEEK` | Antes de salir. |
| is_federal_holiday | boolean | Ese día hay un feriado nacional de Estados Unidos. | Nager.Date, campo `global`, pasado a `is_federal` en Silver | Antes de salir. Es un dato del calendario. |
| is_state_holiday | boolean | Ese día hay un feriado público en al menos un estado. No es feriado nacional. | Nager.Date, feriados con `global` falso y tipo `Public` | Antes de salir. Es un dato del calendario. |
| state_holiday_states | array of string | Estados donde ese día es feriado público. Vacío si no lo es en ninguno. El código es el de `airports.state`, por ejemplo `NC`. | Nager.Date, `counties` de esos feriados, pasado a `states` en Silver | Antes de salir. Es un dato del calendario. |

## dim_airline

Una aerolínea. 14 filas. La clave de negocio es el código IATA.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| airline_sk | int | Clave subrogada. | Gold | Al construir la estrella. |
| airline_code | string | Código IATA de la aerolínea. | `airlines.csv`, `IATA_CODE` | Antes de salir. |
| airline_name | string | Nombre de la aerolínea. | `airlines.csv`, `AIRLINE` | Antes de salir. |

## dim_airport

Un aeropuerto. 322 filas más la fila `-1`. Esa fila representa los códigos numéricos de octubre de 2015, que el CSV no permite vincular con `airports`.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| airport_sk | int | Clave subrogada. `-1` es el miembro sin dato. | Gold | Al construir la estrella. |
| airport_code | string | Código IATA. Nulo en el miembro sin dato. | `airports.csv`, `IATA_CODE` | Antes de salir. |
| airport_name | string | Nombre del aeropuerto. En la fila `-1` es "Sin dato". | `airports.csv`, `AIRPORT` | Antes de salir. |
| city | string | Ciudad. | `airports.csv`, `CITY` | Antes de salir. |
| state | string | Estado. | `airports.csv`, `STATE` | Antes de salir. |
| country | string | País. | `airports.csv`, `COUNTRY` | Antes de salir. |
| latitude | double | Latitud. Nula si la fuente no la trae. | `airports.csv`, `LATITUDE` | Antes de salir. |
| longitude | double | Longitud. Nula si la fuente no la trae. | `airports.csv`, `LONGITUDE` | Antes de salir. |

## dim_weather

Condición de precipitación y de viento en la hora de salida. 12 combinaciones que aparecen en los datos, más la fila `-1`. La precipitación es el acumulado de la hora previa.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| weather_sk | int | Clave subrogada. `-1` es el miembro sin dato. | Gold | Al construir la estrella. |
| precipitation_category | string | `sin_precipitacion` (`<= 0`), `leve` (`< 2,5 mm`), `moderada` (`< 7,6 mm`) o `intensa`. En la fila `-1`, `sin_dato`. | Open-Meteo ERA5, variable `precipitation`, categorizada en Gold | Reanálisis de la hora de salida en punto. Se asume un pronóstico perfecto. |
| wind_category | string | `calmo` (`< 12 km/h`), `brisa` (`< 29 km/h`) o `fuerte`. En la fila `-1`, `sin_dato`. | Open-Meteo ERA5, variable `wind_speed_10m`, categorizada en Gold | Reanálisis de la hora de salida en punto. Se asume un pronóstico perfecto. |

## ml_flight_delay_training

Una fila por vuelo completado con clima en el origen. 4.244.042 filas en una corrida anterior: hay que volver a publicar el número. El clima es el de la hora de salida en punto. Sirve para predecir si la llegada se demora 15 minutos o más. El clima es de reanálisis, no un pronóstico.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| flight_date | date | Metadato de la fila, no es predictora. Fecha del vuelo. | `flights.csv` | Antes de salir. |
| airline_code | string | Predictora de ruta. Código IATA de la aerolínea. | `flights.csv`, `AIRLINE` | Antes de salir. |
| flight_number | int | Metadato de la fila, no es predictora. Número de vuelo. | `flights.csv`, `FLIGHT_NUMBER` | Antes de salir. |
| origin_airport_code | string | Predictora de ruta. Origen. | `flights.csv`, `ORIGIN_AIRPORT`, resuelto a IATA en Silver | Antes de salir. |
| destination_airport_code | string | Predictora de ruta. Destino. | `flights.csv`, `DESTINATION_AIRPORT`, resuelto a IATA en Silver | Antes de salir. |
| month | int | Predictora de calendario. Mes. | `flights.csv`, `MONTH` | Antes de salir. |
| day_of_week | int | Predictora de calendario. 1 es lunes y 7 es domingo. | `flights.csv`, `DAY_OF_WEEK` | Antes de salir. |
| scheduled_departure_hour | int | Predictora de programación. Hora local de salida, de 0 a 23. | `flights.csv`, `SCHEDULED_DEPARTURE`. El valor 2400 pasa a hora 0. | Antes de salir. |
| scheduled_time_minutes | int | Predictora de programación. Duración programada, en minutos. | `flights.csv`, `SCHEDULED_TIME` | Antes de salir. |
| distance_miles | int | Predictora de programación. Distancia, en millas. | `flights.csv`, `DISTANCE` | Antes de salir. |
| is_federal_holiday | boolean | Predictora de calendario. El día es feriado nacional. | Nager.Date, `global` | Antes de salir. |
| origin_state_holiday | boolean | Predictora de calendario. El estado del aeropuerto de origen tiene un feriado público estatal ese día. | Nager.Date, `counties` de los feriados con `global` falso y tipo `Public`, cruzado en Silver con `airports.csv`, `STATE` | Antes de salir. |
| temperature_c | double | Predictora de clima en el origen, en la hora de salida en punto. Grados Celsius. | Open-Meteo ERA5, `temperature_2m` | Reanálisis de esa hora. Pronóstico supuesto perfecto. |
| precipitation_mm | double | Predictora de clima. Acumulado de la hora previa a esa marca, en milímetros. | Open-Meteo ERA5, `precipitation` | Reanálisis de esa hora. Pronóstico supuesto perfecto. |
| snowfall_cm | double | Predictora de clima. Acumulado de la hora previa a esa marca, en centímetros. | Open-Meteo ERA5, `snowfall` | Reanálisis de esa hora. Pronóstico supuesto perfecto. |
| wind_speed_kmh | double | Predictora de clima. Viento a 10 metros en esa marca, en km/h. | Open-Meteo ERA5, `wind_speed_10m` | Reanálisis de esa hora. Pronóstico supuesto perfecto. |
| wind_gusts_kmh | double | Predictora de clima. Ráfagas a 10 metros en esa marca, en km/h. | Open-Meteo ERA5, `wind_gusts_10m` | Reanálisis de esa hora. Pronóstico supuesto perfecto. |
| cloud_cover_pct | double | Predictora de clima. Nubosidad en esa marca, en porcentaje. | Open-Meteo ERA5, `cloud_cover` | Reanálisis de esa hora. Pronóstico supuesto perfecto. |
| airline_delay_rate_prior | double | Predictora histórica. Tasa de llegadas demoradas 15 minutos o más de la aerolínea en días anteriores. Nula si todavía no tiene vuelos completados. | Calculada en Gold sobre vuelos completados de días ya cerrados | Antes de salir. No incluye el día del vuelo ni los días posteriores. |
| origin_delay_rate_prior | double | Predictora histórica. La misma tasa para el aeropuerto de origen, en días anteriores. Nula si todavía no tiene vuelos completados. | Calculada en Gold sobre vuelos completados de días ya cerrados | Antes de salir. No incluye el día del vuelo ni los días posteriores. |
| arrival_delayed_15 | boolean | Etiqueta, no es predictora. La llegada se demoró 15 minutos o más. | `flights.csv`, `ARRIVAL_DELAY >= 15` | Al llegar. Es la única columna que usa la demora de ese vuelo. |
| dataset_split | string | Metadato de la fila, no es predictora. `train`, `validation` o `test`. | Gold. Corte por fecha: entrenamiento hasta el 31 de agosto de 2015, validación hasta el 31 de octubre, prueba noviembre y diciembre. | Se asigna al armar la tabla. El criterio es la fecha del vuelo, que se conoce antes de salir. |

## ml_population_log

Cuántos vuelos de Silver entran a `ml_flight_delay_training` y cuántos se excluyen. Las exclusiones se aplican en orden: cancelados, desviados y sin clima en el origen.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| step | string | Paso de la exclusión, en el orden en que se aplica. | Gold | Al armar la tabla de entrenamiento. |
| rows | bigint | Vuelos en ese paso. | Conteo de Silver y de la población | Al armar la tabla de entrenamiento. |
| reason | string | Por qué se excluyen, o qué es la población que queda. | Gold | Al armar la tabla de entrenamiento. |

## Columnas de la corrida

Todas las tablas Gold agregan estas dos. No son atributos de negocio ni predictoras.

| Columna | Tipo | Descripción | Origen | Momento de disponibilidad |
|---|---|---|---|---|
| _batch_id | string | Identificador de la corrida. Si el parámetro viene vacío, es el timestamp UTC. | La corrida | Al escribir la tabla. |
| _ingested_at | timestamp | Momento de la escritura. | La corrida | Al escribir la tabla. |
