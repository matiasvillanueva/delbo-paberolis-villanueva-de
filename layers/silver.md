# Silver

Bronze guarda el archivo. Silver tiene que publicar una fila que el resto del pipeline pueda usar sin volver a acordarse de cómo vino el CSV: tipos, nombres de negocio y una clave que identifique al vuelo. Gold no lee Bronze justamente para no saltarse esta capa.

Todo está en `silver/build_silver.py`. Corre después de los tres notebooks de Bronze. No pide parámetros porque esta entrega tiene un solo catálogo, `delbo-paberolis-villanueva-de`. `build_silver` escribe primero aerolíneas, aeropuertos, feriados y clima, y después los vuelos, usando el dataframe de aeropuertos ya conformado. Si los vuelos se escribieran antes, el join contra aeropuertos leería la tabla vieja. Al final van los controles, porque tienen que mirar lo que quedó escrito, no el dataframe a medio armar. Cada tabla pasa por `with_batch` y `overwrite` (`commons/tables.py`). `resolve_batch_id` (`commons/batch.py`) pone el lote.

## Por qué no se tira ningún vuelo

La tabla de hechos va a pedir el vuelo programado, cancelado o no. Si Silver borrara los cancelados, los desviados o los de octubre, Gold no podría cumplir ese grano y la pérdida ya no se vería. `conform_flights` no filtra. Conserva la operación real, el estado y las causas de demora: Silver es la visión completa, y es Gold quien decide qué columnas pueden salir hacia una predictora. Los flags `is_cancelled` e `is_diverted` comparan el texto `"1"` porque en Bronze todo sigue siendo string. Las demoras y las duraciones se castean a entero para poder promediarlas.

## Por qué octubre no se traduce

Esos 486.165 vuelos traen origen y destino como id numérico, no como código IATA. El mapa de ids del BTS no vino en las tres fuentes. Inventar una tabla de equivalencias dejaría un join que nadie puede auditar y que se rompería el día que el número signifique otro aeropuerto. `conform_flights` hace un left join contra los aeropuertos ya conformados. Si `ORIGIN_AIRPORT` o `DESTINATION_AIRPORT` no está en el catálogo, el código tipado queda nulo y el valor original se conserva en `origin_airport_raw` y `destination_airport_raw`. El vuelo sigue en la tabla. Lo que no se pudo resolver queda visible, en vez de desaparecer.

## Por qué la clave lleva el destino crudo

Fecha, aerolínea, número, origen y salida programada no alcanzan. En los datos hay dos vuelos distintos que comparten esos campos y se separan por el destino. Sin el destino, el control de duplicados marcaría un vuelo legítimo o, peor, dejaría pasar dos vuelos como si fueran uno. La clave usa las columnas crudas y no las tipadas: en octubre las tipadas son nulas, y dos vuelos de octubre con el mismo número quedarían indistinguibles. La clave no se materializa como columna. Vive en `FLIGHT_KEY`, que usan los controles, y Gold la vuelve a usar para numerar `flight_sk`. Si cada capa armara la clave con otras columnas, el mismo vuelo tendría dos identidades.

## Por qué 2400 es medianoche, y por qué el clima no usa esa hora exacta

En el archivo de Kaggle la salida puede venir como `2400`. Eso es medianoche, no las 24. El clima tiene horas de 0 a 23. Dejar el 24 haría que el vuelo busque una fila `T24:00` que Open-Meteo no devuelve, y quedaría sin clima por un formato. En el volume que está cargado el máximo es `2359` y el mínimo `0001`: el `2400` no apareció en esta extracción. La regla queda igual, para cuando el valor llegue. `scheduled_hour` y `scheduled_minute`, en Python puro, pasan `2400` a hora 0 y minuto 0. Están en `tests/test_gold_rules.py` porque la regla es chica y no necesita Spark. Dentro de `conform_flights` el `when` sobre `"2400"` hace lo mismo. `scheduled_departure_hour` guarda esa hora ya corregida, la de reloj, porque la pregunta de a qué hora sale el vuelo sigue siendo la hora programada.

`departure_local_time` baja los minutos. El vuelo de las 14:35 queda en `2015-07-14T14:00`, igual que `weather_local_time`. La precipitación de esa fila es el acumulado de la hora anterior, así que el cruce no usa nada posterior a la salida. La hora y el minuto programados siguen en `scheduled_departure_hour` y `scheduled_departure_minute`.

## Por qué los catálogos solo se renombran

`conform_airlines` deja una fila por aerolínea, clave `airline_code`. `conform_airports` deja una fila por aeropuerto, clave `airport_code`, con latitud y longitud en double. Si venían vacías, el cast las deja nulas en lugar de cero: un cero sería una coordenada en el Atlántico y se le podría pedir clima por error. ECP, PBG y UST siguen en la tabla. No recibieron clima porque no tienen coordenada, pero borrarlos haría que un vuelo que sí los usa como destino parezca un aeropuerto desconocido.

## Por qué la precipitación no se corre de hora

Bronze guarda el JSON tal como llegó. `hourly_rows` lo abre y `_local_time` pasa la etiqueta de la API a hora de reloj: `timezone=auto` usa un desfase fijo y no aplica el horario de verano, y la salida programada sí es hora de reloj. `unique_local_hours` deja una fila por aeropuerto y hora. El 8 de marzo, en los aeropuertos con horario de verano, ese día tiene 23 horas. El 1 de noviembre la 01:00 ocurre dos veces; queda la primera según el `time` de la API, para que la clave sea única.

Open-Meteo define `precipitation` y `snowfall` como lo acumulado en la hora anterior a la marca, no como lo que cae durante esa hora. Correrlas una hora haría que el número coincidiera mejor con "lo que pasó mientras el avión salía", pero sería otra definición, y el enunciado pide tener presente la de la API al unir con la salida. `conform_weather` cambia los nombres y parte `local_time` en fecha y hora. No desplaza nada. Las columnas se llaman `precipitation_mm` y `snowfall_cm` para que el significado no dependa de acordarse de la documentación de Open-Meteo. Queda una fila por aeropuerto y hora de reloj. Para 50 aeropuertos y un año son cerca de 438.000 filas. Si cambia el corte, se rearma desde `weather_raw` sin volver a la API.

## Por qué el feriado federal es `global`

Nager.Date mezcla en la misma respuesta el feriado nacional y el de un estado. Si todo `holidays` prendiera el calendario, un feriado de un solo estado se vería como feriado de Estados Unidos y la predictora mentiría para el resto del país. `conform_holidays` castea la fecha y copia `global` a `is_federal`. El feriado estatal se queda en la tabla, con el flag en falso, por si más adelante alguien quiere usarlo. Gold filtra por ese flag y no tiene que volver a interpretar el JSON.

## Por qué los controles no frenan el job

El enunciado pide el resultado de los controles y deja al grupo cuáles detienen la corrida. Una clave nula o duplicada sí sería un fallo de esta capa: no se podría identificar el vuelo. Un aeropuerto que no está en el catálogo, en este archivo, es octubre. Son 486.165 filas y son la fuente, no un bug de la carga. Si ese control cortara el pipeline, Gold no se podría construir y el análisis perdería un mes entero para señalar algo que ya sabemos.

`quality_results` cuenta filas y no las borra. Borrarlas escondería el problema en vez de medirlo. La clave nula mira las seis columnas de `FLIGHT_KEY`. La duplicada agrupa por esas seis y cuenta grupos con más de una fila. El tercer control suma aerolíneas que no están en `airlines` y vuelos con origen o destino nulo. `passed` es verdadero solo cuando `failed_rows` es 0, para que un tablero no tenga que reinterpretar el conteo. El notebook muestra la tabla y sigue.

En la corrida `20261209T220000Z` los dos primeros controles dieron 0. El tercero dio 486.165, todos los vuelos de octubre. Es el resultado esperado de no traducir esos ids.

## Qué queda escrito

- `airlines`: una fila por aerolínea.
- `airports`: una fila por aeropuerto. Latitud y longitud en double.
- `holidays`: una fila por feriado, con `is_federal`.
- `weather_hourly`: una fila por aeropuerto y hora de reloj. La precipitación es el acumulado de la hora previa a esa marca.
- `flights`: una fila por vuelo programado, incluidos cancelados, desviados y octubre.
- `quality_results`: los tres controles de la corrida.
