# Bronze: full load

Decisiones de la capa Bronze para el trabajo de vuelos domésticos 2015. El catálogo es `delbo-paberolis-villanueva-de`. Los esquemas `bronze`, `silver` y `gold` ya existen y están vacíos. El volume `bronze.csv` ya tiene los tres archivos:

- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airlines.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airports.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/flights.csv` (~592 MB)

El orden es fijo. Primero los tres CSV pasan a tablas. Clima y feriados leen esas tablas y piden a la API solo lo que hace falta: ciudades de origen con vuelos, y feriados que caen en una fecha que existe en `flights`. No se llama por vuelo ni por hora.

Cada corrida es un full load: vuelve a leer la fuente completa y hace overwrite. No hay modo incremental.

```mermaid
flowchart LR
  csvVol[volume bronze.csv]
  nb1[ingest_flights]
  flights[airlines airports flights]
  nb2[ingest_weather]
  nb3[ingest_holidays]
  meteo[Open-Meteo]
  nager[Nager.Date]
  hourly[weather_hourly]
  hol[holidays]
  csvVol --> nb1 --> flights
  flights --> nb2
  flights --> nb3
  meteo --> nb2 --> hourly
  nager --> nb3 --> hol
```

## Código

Notebooks de Databricks (`.py` con `# Databricks notebook source`) en `bronze/`:

- `bronze/ingest_flights.py`
- `bronze/ingest_weather.py`
- `bronze/ingest_holidays.py`

La escritura, el log y el armado de la URL viven en `src/bronze/`, para que el notebook sea solo el punto de entrada. Widgets, con default de este workspace:

- `catalog` = `delbo-paberolis-villanueva-de`
- `batch_id` = timestamp de la corrida si viene vacío
- `volume_path` = `/Volumes/delbo-paberolis-villanueva-de/bronze/csv`
- `start_date` / `end_date` = `2015-01-01` / `2015-12-31`
- `top_n` = `50`

## Tablas

Todo en `{catalog}.bronze`. Los CSV se leen con header y sin inferir tipos: las columnas de origen quedan string. Solo se agregan `_source_file`, `_batch_id` y `_ingested_at`. Las tablas que vienen de una API llevan `_source_url` en lugar de `_source_file`.

- `airlines`, `airports`, `flights`: overwrite completo del archivo. No se renombra, no se castea y no se corrigen los códigos de aeropuerto. Estas tres tablas son la entrada de los otros dos notebooks.
- `weather_hourly`: una fila por aeropuerto de origen y hora local en la que sale al menos un vuelo. `local_time` es la hora de reloj del aeropuerto (`yyyy-mm-ddTHH:mm`), `time` es la etiqueta que devolvió la API, y las seis variables van tal como llegan. No se guarda el resto de las horas del año.
- `weather_raw`: una fila por aeropuerto pedido, con la URL y el JSON crudo, para poder reprocesar sin volver a la API. Es la copia fiel; `weather_hourly` se deriva de esta tabla.
- `holidays`: una fila por feriado cuya fecha aparece en `flights`, con los campos de la API sin renombrar. Una misma fecha puede tener varias filas (feriado federal y feriados estatales).
- `ingestion_log`: append. Cada carga deja tabla destino, de dónde salió, cuándo, qué lote, cuántas filas escribió, cuántas rechazó y si falló. En la carga de feriados, `raw_response` guarda el JSON completo de la respuesta.
- `ingestion_rejects`: los rechazos de cada tabla destino se reemplazan en cada corrida. Entran las líneas de CSV que no tienen las columnas del encabezado, con la línea cruda, y las cargas que fallan, con el error. Si la corrida sale limpia, no quedan rechazos viejos de esa tabla.

Si falta un archivo o una llamada falla después de los reintentos, el notebook registra el rechazo y falla. El dato anterior no se pisa con un snapshot a medias: el overwrite de Delta es atómico y ocurre solo después de una lectura exitosa.

Lo que se vio en los datos reales del volume:

- `flights.csv` tiene 5.819.079 filas. Todo octubre de 2015 (486.165 vuelos) trae origen y destino como id numérico en lugar de código IATA. El resto del año usa IATA.
- `airports.csv` tiene 322 aeropuertos. Tres no tienen coordenada: ECP, PBG y UST.

## Vuelos

Lee los tres CSV del volume y reemplaza `airlines`, `airports` y `flights`. Sin estas tablas no se llama a ninguna API.

## Clima

Corre después de vuelos y solo usa esas tablas.

Qué se pide. Los 50 aeropuertos de origen con más vuelos que existan en `airports` y tengan latitud y longitud. Son ciudades de vuelo: un aeropuerto que no aparece como origen no se consulta, y los ids numéricos del CSV tampoco, porque no tienen coordenada. Sin ese filtro, dos ids numéricos de octubre entrarían al top 50 y ocuparían el lugar de dos aeropuertos reales. El tope de 50 es el recorte del enunciado para no gastar la cuota.

Cómo se pide. Una llamada por aeropuerto a `https://archive-api.open-meteo.com/v1/archive`, con `timezone=auto` y las variables `temperature_2m`, `precipitation`, `snowfall`, `wind_speed_10m`, `wind_gusts_10m`, `cloud_cover`. La API devuelve una serie horaria; no acepta una hora suelta. Por eso no se hace una request por hora ni por vuelo. El rango de fechas es el de las salidas de ese aeropuerto, con un día de margen a cada lado (ver la hora local, abajo).

La hora local. Con `timezone=auto`, Open-Meteo no devuelve la hora de reloj: etiqueta toda la serie con un offset fijo y no aplica el horario de verano. Atlanta, por ejemplo, llega con `GMT-5` también en julio, cuando el reloj local está en UTC-4. `SCHEDULED_DEPARTURE` sí es hora de reloj. Para alinearlas, cada hora de la API se pasa a UTC con `utc_offset_seconds` y de ahí a la zona horaria del aeropuerto (`timezone` de la respuesta). El resultado es `local_time`. El margen de un día existe por esto: en horario de verano, la primera hora de reloj del rango queda etiquetada en el día anterior.

Qué se guarda. De esa serie se deja una sola fila por hora local, y solo si en `flights` hay al menos una salida programada de ese aeropuerto en esa hora. Las seis variables quedan en esa fila. El resto de las horas se descarta. El día que termina el horario de verano (1 de noviembre de 2015) la 01:00 local ocurre dos veces; se conserva la primera, para que aeropuerto + hora local sea única.

Cuota. El enunciado fija 600 llamadas por minuto, 5.000 por hora y 10.000 por día, medidas por peso. Un año de un aeropuerto pesa unas 15,7 llamadas, así que el full load de 50 consume cerca de 790 de las 10.000 diarias. Antes de llamar, el notebook imprime ese costo. Entre llamadas espera lo que indica el peso (unos 1,6 s) para no pasar las 600 por minuto, de modo que solo las esperas suman unos 80 segundos. Ante HTTP 429, error 5xx o falla de red reintenta hasta 4 veces, con esperas de 15, 30 y 60 s. Cada corrida vuelve a pedir las 50 y reemplaza `weather_raw` y `weather_hourly`.

## Feriados

Una sola llamada a `https://date.nager.at/api/v3/PublicHolidays/2015/US`. De la respuesta se conservan únicamente los feriados cuya fecha existe en `flights`. Es la fuente opcional F3. Si el rango de fechas abarcara más de un año, se hace una llamada por año.

## Pruebas

El enunciado pide pruebas de la transformación y deja el alcance al grupo. El mínimo es un test local, sin cluster, de la función que elige los 50 orígenes con coordenada. Esa decisión cambia a qué ciudades se les pide clima. Está en `tests/test_airports.py` y se corre con `pytest`.

## Plata, después de Bronze

Silver es el mismo negocio, ya tipado y con claves, para que Gold A y Gold B se armen con joins. Una fila de negocio por entidad. Full load con overwrite, igual que Bronze. Gold lee Silver. La estrella y `ml_flight_delay_training` no se arman desde Bronze.

- `silver.airlines`: una fila por aerolínea. Clave `airline_code` (IATA). `airline_name` string.
- `silver.airports`: una fila por aeropuerto. Clave `airport_code` (IATA). Nombre, ciudad, estado, país, latitud y longitud en double.
- `silver.flights`: una fila por vuelo programado, incluidos cancelados y desviados. Clave natural `flight_date + airline_code + flight_number + origin_airport_code + scheduled_departure`. Fecha como date, horarios de programación como hora y minuto, demoras y distancia como números, cancelado y desviado como boolean. Conserva la operación real (`arrival_delay`, causas, etc.) porque es el hecho. Gold B es quien no las usa como predictoras.
- `silver.weather_hourly`: una fila por aeropuerto de origen, fecha local y hora, tomadas de `local_time` de Bronze. Clave `airport_code + weather_date + weather_hour`. Las seis variables en double. Precipitación y nieve quedan nombradas como acumulado de la hora previa, que es lo que devuelve la API.
- `silver.holidays`: una fila por fecha feriada presente en los vuelos. Clave `holiday_date`. Nombre local, nombre, país y tipos.
- `silver.quality_results`: el resultado de los controles, una fila por regla y corrida. El mínimo es tres reglas: clave natural de `flights` nula, clave natural duplicada, y aerolínea o aeropuerto que no existe en su dimensión.

Los códigos numéricos de aeropuerto que aparecen desde octubre de 2015 no matchean `airports`. En Silver se dejan con `airport_code` nulo y el valor crudo en `origin_airport_raw` / `destination_airport_raw`. Esos vuelos caen en el control de aeropuerto inexistente. No se inventa un mapa que no está en las fuentes.
