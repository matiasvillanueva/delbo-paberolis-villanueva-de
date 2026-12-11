# Silver

Lee Bronze y publica la visión conformada: tipos, claves y nombres de negocio. Un full load reemplaza las tablas. Gold no lee Bronze.

Todo el proceso está en `silver/build_silver.py`. Corre después de los tres notebooks de Bronze, no pide parámetros y escribe en `delbo-paberolis-villanueva-de`. `build_silver` es el orden: primero aerolíneas, aeropuertos, feriados y clima; después los vuelos, usando el dataframe de aeropuertos ya conformado; al final los controles. Cada tabla pasa por `with_batch` y `overwrite` (`commons/tables.py`): Delta, `overwriteSchema`, y el conteo de lo que quedó. `resolve_batch_id` (`commons/batch.py`) pone el lote de la corrida.

## No se tira ningún vuelo

El grano es el vuelo programado, el mismo que va a pedir la tabla de hechos. Cancelados, desviados y los de octubre siguen en `flights`. Silver es la visión completa: conserva la operación real, el estado y las causas de demora. Gold decide cuáles de esas columnas pueden salir de esta capa.

`conform_flights` arma esa fila. No filtra. Los flags `is_cancelled` e `is_diverted` salen de comparar el texto `"1"`. Las demoras y las duraciones se castean a entero.

## El id numérico de octubre no se traduce

Esos 486.165 vuelos traen origen y destino como id, no como código IATA. El mapa de ids del BTS no vino en las tres fuentes, así que no se inventa una correspondencia.

`conform_flights` hace un left join contra los aeropuertos ya conformados. Si `ORIGIN_AIRPORT` o `DESTINATION_AIRPORT` no está en el catálogo, `origin_airport_code` y `destination_airport_code` quedan nulos y el valor original se conserva en `origin_airport_raw` y `destination_airport_raw`.

## La clave natural incluye el destino crudo

Fecha + aerolínea + número + origen crudo + destino crudo + salida programada. Sin el destino, dos vuelos distintos comparten el resto de los campos. Por eso la clave usa las columnas crudas y no las tipadas: las tipadas son nulas en octubre y no distinguen el vuelo.

Esa clave no se materializa como una columna. La usan los controles, en `FLIGHT_KEY`, y Gold la vuelve a usar para numerar `flight_sk`.

## La hora 2400 es medianoche

Aparece en los horarios reales del CSV. El clima está en horas 0 a 23, así que 2400 no se puede unir si se deja como 24. Se guarda como hora 0 y minuto 0.

`scheduled_hour` y `scheduled_minute` son la misma regla en Python puro, para probarla sin Spark (`tests/test_gold_rules.py`). Dentro de `conform_flights` el `when` sobre `"2400"` hace lo mismo en Spark: rellena la salida a cuatro dígitos, pasa 2400 a 0 y arma `departure_local_time` como `yyyy-mm-ddTHH:00`, la misma forma que `weather_local_time`.

## Los catálogos se renombran, no se depuran

`conform_airlines` deja una fila por aerolínea, clave `airline_code`. `conform_airports` deja una fila por aeropuerto, clave `airport_code`, con latitud y longitud en double. Si venían vacías, quedan nulas. ECP, PBG y UST siguen en la dimensión aunque no recibieron clima en Bronze: son aeropuertos reales, no filas malas.

## La precipitación no se corre de hora

Open-Meteo define `precipitation` y `snowfall` como el acumulado de la hora anterior. Correrlas una hora sería otra decisión, y el enunciado pide tener presente ese significado al unir con la salida.

`conform_weather` pasa las seis mediciones a nombres de negocio y parte `local_time` en fecha y hora. No desplaza nada. Las columnas se llaman `precipitation_mm` y `snowfall_cm` para que el significado quede en el nombre. Queda una fila por aeropuerto y hora local.

## Feriado federal es `global`

Nager.Date marca así los feriados nacionales. Un feriado de algunos estados no debe entrar al calendario ni a las predictoras.

`conform_holidays` castea la fecha y copia `global` a `is_federal`. El feriado estatal queda en la tabla, con `is_federal` en falso. Gold filtra por ese flag.

## Los controles se registran y no frenan el job

El enunciado pide el resultado de los controles y deja al grupo cuáles detienen la corrida. Los códigos de octubre no tienen aeropuerto en el catálogo: eso es un dato de la fuente, no un fallo de la carga. Si ese control cortara el pipeline, Gold no se podría construir.

`quality_results` cuenta filas, no las borra. La clave nula mira las seis columnas de `FLIGHT_KEY`. La duplicada agrupa por esas seis y cuenta grupos con más de una fila. El tercer control suma aerolíneas que no están en `airlines` y vuelos con origen o destino nulo. `passed` es verdadero cuando `failed_rows` es 0. El notebook muestra la tabla y sigue.

En la corrida `20261209T220000Z` los dos primeros controles dieron 0 filas. El tercero dio 486.165, todos los vuelos de octubre.

## Qué queda escrito

- `airlines`: una fila por aerolínea.
- `airports`: una fila por aeropuerto. Latitud y longitud en double.
- `holidays`: una fila por feriado, con `is_federal`.
- `weather_hourly`: una fila por aeropuerto y hora local. La precipitación es el acumulado de la hora previa.
- `flights`: una fila por vuelo programado, incluidos cancelados, desviados y octubre.
- `quality_results`: los tres controles de la corrida.
