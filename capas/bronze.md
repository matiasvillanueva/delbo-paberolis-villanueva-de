# Bronze: full load

Copia fiel de las fuentes, con trazabilidad de cada carga. El catálogo es `delbo-paberolis-villanueva-de`. Los esquemas ya existen. El volume `bronze.csv` tiene los tres archivos:

- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airlines.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airports.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/flights.csv` (~592 MB, 5.819.079 filas)

El orden es fijo. Primero los tres CSV pasan a tablas. Clima y feriados leen esas tablas y piden a la API solo lo que hace falta. No se llama por vuelo ni por hora.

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

Cada corrida es un full load: vuelve a leer la fuente completa y reemplaza la tabla. No hay modo incremental.

## Cómo arranca una carga

Decidimos que cada corrida reemplace la tabla entera y deje registro de lo que escribió y de lo que rechazó. No hay watermark: el dataset es un año cerrado y re-ejecutar no puede duplicar filas. El overwrite de Delta ocurre después de una lectura exitosa, así que un fallo deja el dato anterior.

`resolve_batch_id` (`commons/batch.py`) pone el id del lote: el widget, o el timestamp UTC si viene vacío. `with_batch` (`commons/tables.py`) agrega `_batch_id` y `_ingested_at`. `overwrite` (`commons/tables.py`) hace el replace con `overwriteSchema` y devuelve cuántas filas quedaron. `audited_load` (`commons/audit.py`) envuelve esa escritura: si termina bien, appendea `ingestion_log` con estado `ok`; si falla o se cancela, deja el error en el log y en `ingestion_rejects`, y vuelve a lanzar la excepción para que el notebook falle. Captura `BaseException` a propósito: una corrida cancelada no puede quedar como exitosa. Los rechazos de esa tabla se reemplazan en cada corrida, así una corrida limpia no arrastra rechazos viejos.

El control de negocio no vive acá. Bronze solo registra líneas de CSV mal formadas y llamadas que fallan. Clave duplicada y aeropuerto inexistente se miran en Silver.

## Vuelos, aerolíneas y aeropuertos

Notebook `bronze/ingest_flights.py`. Sin estas tres tablas no se llama a ninguna API.

Decidimos guardar el CSV como texto, con los nombres de columna de origen. No se castea, no se renombra y no se corrige el código de aeropuerto. Todo octubre de 2015 (486.165 vuelos) trae origen y destino como id numérico en lugar de IATA; el resto del año usa IATA. Eso se resuelve en Silver. Si Bronze lo "arreglara", no se podría cambiar la regla de limpieza y reprocesar.

`load_flights` recorre los tres archivos del volume y llama a `load_csv` por cada uno. `load_csv` lee el encabezado, arma un esquema de strings más una columna `_corrupt_record`, y separa las líneas que no tienen las columnas del encabezado. Esas líneas no entran a la tabla: van a `ingestion_rejects` con la línea cruda. El resto se escribe con `overwrite` en `airlines`, `airports` y `flights`, más `_source_file`. Así no se pierde una línea mala en silencio y tampoco se inventa un tipo.

`airports.csv` tiene 322 aeropuertos. Tres no tienen coordenada: ECP, PBG y UST.

Defaults: `catalog` = `delbo-paberolis-villanueva-de`, `volume_path` = `/Volumes/delbo-paberolis-villanueva-de/bronze/csv`.

## Clima

Notebook `bronze/ingest_weather.py`. Corre después de vuelos y solo usa esas tablas. `load_weather` pide el clima y reemplaza `weather_raw` y `weather_hourly`.

Decidimos consultar solo los 50 aeropuertos de origen con más vuelos. El enunciado recorta así para no gastar la cuota. Entran los que existen en `airports` y tienen latitud y longitud. Un id numérico de octubre no tiene coordenada y no ocupa un lugar del ranking. Un aeropuerto que no es origen tampoco se consulta. ECP, PBG y UST quedan afuera por la misma razón.

`top_origins` agrupa `flights` por `ORIGIN_AIRPORT` y cruza con las coordenadas. `coordinates_by_code` descarta latitud o longitud vacía. `select_top_origins` ordena por cantidad descendente y, en empate, por código, y se queda con `top_n`. Esa función no usa Spark: `tests/test_airports.py` la corre en la máquina local. El default de `top_n` es 50.

Decidimos una llamada por aeropuerto, no por vuelo ni por hora. La API de archivo devuelve la serie horaria del rango; pedir una hora suelta no reduce el costo y multiplicaría las llamadas. `archive_url` arma `https://archive-api.open-meteo.com/v1/archive` con `timezone=auto` y las variables `temperature_2m`, `precipitation`, `snowfall`, `wind_speed_10m`, `wind_gusts_10m`, `cloud_cover`.

`call_weight` estima el costo con la cota de Open-Meteo de 2023: días / 14 por variables / 10, con un piso de 1. Seis variables y un año pesan cerca de 15,7; 50 aeropuertos, cerca de 790 de las 10.000 diarias. `seconds_between_calls` espera `60 * peso / 600` segundos, unos 1,6 s, para no pasar las 600 por minuto. `fetch_weather` imprime ese costo, llama y duerme entre pedidos. `fetch` (`commons/http.py`) hace el GET y devuelve el cuerpo crudo. Reintenta hasta 4 veces ante HTTP 429, errores 5xx y fallas de red, con esperas de 15, 30 y 60 s. Otro 4xx corta en el primer intento: el pedido está mal y repetirlo gasta cuota.

Decidimos pedir un día de margen a cada lado del rango de salidas de ese aeropuerto. `timezone=auto` etiqueta toda la serie con un offset fijo y no aplica el horario de verano. En verano, la primera hora de reloj queda etiquetada en el día anterior y sin el margen no vendría. `_request_range` suma ese día.

Decidimos guardar la hora de reloj, no la etiqueta de la API. `SCHEDULED_DEPARTURE` es hora de reloj del aeropuerto. `_local_time` toma el timestamp sin zona, le resta `utc_offset_seconds` y lo convierte a la zona `timezone` de la respuesta. El resultado, `local_time`, es `yyyy-mm-ddTHH:mm` y se puede igualar con la salida programada. Se usa timestamp sin zona para no depender de la zona de la sesión de Spark. `hourly_rows` abre el JSON en una fila por hora y aplica esa conversión.

Decidimos no guardar el año completo. De la serie se deja una fila por hora local en la que hay al menos una salida programada. `departure_hours` hace un semi-join con las horas de `flights`. La fecha y la hora de esa salida las arman `flight_date` y `departure_hour` (`commons/flights.py`), las mismas que usan los feriados, para que las dos fuentes hablen de los mismos días. El JSON crudo queda en `weather_raw` para poder rearmar `weather_hourly` sin volver a la API.

El 1 de noviembre de 2015 la 01:00 local ocurre dos veces, porque termina el horario de verano. Decidimos quedarnos con la primera según el `time` de la API, para que aeropuerto + hora local sea única. Eso también lo hace `departure_hours`.

`weather_hourly` queda con `local_time` (hora de reloj), `time` (etiqueta de la API) y las seis variables tal como llegan. Cada corrida vuelve a pedir los 50.

## Feriados

Notebook `bronze/ingest_holidays.py`. Es la fuente opcional F3.

Decidimos una llamada por año, y quedarnos solo con los feriados cuya fecha aparece en `flights`. Un feriado de un día sin vuelos no se puede unir con nada. Para este trabajo el rango es 2015 y la llamada es una sola: `https://date.nager.at/api/v3/PublicHolidays/2015/US`.

`load_holidays` arma las URLs, filtra los vuelos con `flights_in_range` (`commons/flights.py`) y arma el conjunto de fechas con `flight_date`. `fetch` trae el JSON. Se descartan los feriados fuera de esas fechas. Los campos no se renombran: cuál es nacional lo decide Silver, con `global`. La respuesta completa queda en `ingestion_log.raw_response`, para poder rearmar la tabla sin volver a la API. Una misma fecha puede tener varias filas (feriado federal y feriados estatales).

## Qué queda escrito

Todo en `{catalog}.bronze`. Los CSV agregan `_source_file`, `_batch_id` y `_ingested_at`. Las tablas de API llevan `_source_url` en lugar de `_source_file`.

- `airlines`, `airports`, `flights`: overwrite completo del archivo.
- `weather_raw`: una fila por aeropuerto pedido, con la URL y el JSON crudo.
- `weather_hourly`: una fila por aeropuerto de origen y hora local con al menos una salida.
- `holidays`: una fila por feriado cuya fecha aparece en `flights`.
- `ingestion_log`: append. Tabla destino, origen, tiempos, lote, filas escritas, filas rechazadas y si falló.
- `ingestion_rejects`: reemplazo por tabla destino. Líneas de CSV mal formadas, o el error si la carga falló.

Si falta un archivo o una llamada falla después de los reintentos, el notebook registra el rechazo y falla.

## Pruebas

El enunciado pide pruebas de la transformación y deja el alcance al grupo. El mínimo de esta capa es el ranking de los 50 orígenes con coordenada, `select_top_origins`, en `tests/test_airports.py`. Se corre con `pytest`, sin cluster.

Silver y Gold están en `capas/silver.md` y `capas/gold.md`. Gold lee Silver, no Bronze.
