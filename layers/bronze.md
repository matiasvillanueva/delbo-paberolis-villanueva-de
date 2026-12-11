# Bronze: full load

Bronze tiene que poder reprocesar. Si mañana cambia una regla de Silver, la fuente no puede haberse perdido ni "mejorado" de paso. Por eso esta capa copia lo que llegó, con el nombre de columna de origen, y anota de dónde salió, cuándo y en qué lote.

El catálogo es `delbo-paberolis-villanueva-de`. Los esquemas ya existen. El volume `bronze.csv` tiene los tres archivos:

- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airlines.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airports.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/flights.csv` (~592 MB, 5.819.079 filas)

Clima y feriados no pueden pedirse a ciegas: necesitan saber qué aeropuertos tuvieron vuelos y qué días existen. Por eso el orden es fijo. Primero los CSV pasan a tablas. Después las dos APIs leen esas tablas y piden solo lo que se puede unir.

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

## Por qué cada corrida reemplaza la tabla

El año 2015 está cerrado. No llega un archivo nuevo cada día, así que un watermark no tiene nada que recordar y un modo incremental solo serviría para duplicar filas si alguien vuelve a correr el notebook. El full load vuelve a leer la fuente y reemplaza la tabla.

Eso tiene un riesgo: si la escritura empezara antes de terminar la lectura, un fallo dejaría la tabla a medias. `overwrite` (`commons/tables.py`) hace el replace de Delta después de tener el dataframe, con `overwriteSchema`, y devuelve cuántas filas quedaron. Si la lectura falla antes, el snapshot anterior sigue ahí.

Hace falta saber qué corrida escribió qué. `resolve_batch_id` (`commons/batch.py`) usa el widget y, si viene vacío, el timestamp UTC, para que dos corridas no compartan lote por accidente. `with_batch` agrega `_batch_id` y `_ingested_at`. `audited_load` (`commons/audit.py`) envuelve la escritura. Si termina, appendea `ingestion_log` con estado `ok`. Si falla o alguien cancela la corrida, deja el error en el log y en `ingestion_rejects` y vuelve a lanzar la excepción: el notebook tiene que quedar en rojo. Captura `BaseException` porque una cancelación no es un `Exception` común y, si se escapara, el log diría que la carga salió bien. Los rechazos de esa tabla se reemplazan en cada corrida. Si no, una corrida limpia seguiría mostrando las líneas malas de la anterior y no se sabría cuál es el estado actual.

Los controles de negocio no están acá. Una clave duplicada o un aeropuerto que no existe son preguntas sobre el dato ya cargado. Mezclarlas con "el archivo no se pudo leer" haría que un octubre con ids numéricos, que es un dato de la fuente, se vea igual que un CSV roto. Eso se mira en Silver.

## Por qué el CSV queda como texto

Notebook `bronze/ingest_flights.py`. Sin `airlines`, `airports` y `flights` no hay a quién pedirle clima ni con qué fechas filtrar feriados.

Todo octubre de 2015, 486.165 vuelos, trae origen y destino como id numérico. El resto del año trae código IATA. Si Bronze casteara o tradujera ese id, la regla quedaría escondida en la copia y no se podría cambiar sin volver a Kaggle. La traducción, si algún día aparece el mapa del BTS, es de Silver. Por eso las columnas quedan string, con el nombre de origen, y no se renombra nada.

`load_flights` recorre los tres archivos del volume. `load_csv` lee el encabezado y arma un esquema de strings más `_corrupt_record`. Una línea que no tiene las columnas del encabezado no entra a la tabla: va a `ingestion_rejects` con la línea cruda. Perderla en silencio impediría saber si el archivo vino truncado. El resto se escribe con `overwrite`, más `_source_file`.

`airports.csv` tiene 322 aeropuertos. ECP, PBG y UST no tienen coordenada. No se les puede pedir clima, pero siguen en la tabla: son aeropuertos del catálogo, no filas rotas.

Defaults: `catalog` = `delbo-paberolis-villanueva-de`, `volume_path` = `/Volumes/delbo-paberolis-villanueva-de/bronze/csv`.

## Por qué el clima no se pide por vuelo ni por hora

Notebook `bronze/ingest_weather.py`. `load_weather` corre después de los CSV y reemplaza `weather_raw` y `weather_hourly`.

El enunciado recorta a 50 orígenes para no gastar la cuota de Open-Meteo. Pedir los 322 aeropuertos, o cualquier aeropuerto que no es origen, pagaría llamadas que ninguna pregunta usa. `top_origins` agrupa `flights` por `ORIGIN_AIRPORT`. `coordinates_by_code` descarta latitud o longitud vacía, porque la API no tiene a dónde ir sin una coordenada. Un id numérico de octubre y ECP, PBG y UST caen por ese filtro y no ocupan un lugar del ranking. `select_top_origins` ordena por cantidad de vuelos y, en empate, por código: sin el desempate, dos corridas podrían elegir aeropuertos distintos. El default de `top_n` es 50. La función no usa Spark y está en `tests/test_airports.py`.

La API de archivo devuelve, en una respuesta, la serie horaria del rango. Una llamada por vuelo o por hora pediría lo mismo muchas veces y se comería la cuota. `archive_url` arma `https://archive-api.open-meteo.com/v1/archive` con `timezone=auto` y las variables `temperature_2m`, `precipitation`, `snowfall`, `wind_speed_10m`, `wind_gusts_10m`, `cloud_cover`. Hay una llamada por aeropuerto.

`call_weight` usa la cota publicada por Open-Meteo en 2023, días / 14 por variables / 10, con piso 1. La fórmula pudo cambiar, así que se usa como techo, no como factura. Seis variables y un año pesan cerca de 15,7; 50 aeropuertos, cerca de 790 de las 10.000 diarias. `seconds_between_calls` espera `60 * peso / 600` segundos, unos 1,6 s, para no pasar las 600 por minuto. `fetch_weather` imprime ese costo antes de llamar, para poder abortar si el número no cierra. `fetch` (`commons/http.py`) reintenta hasta 4 veces ante HTTP 429, errores 5xx y fallas de red, con esperas de 15, 30 y 60 s. Otro 4xx no se reintenta: el pedido está mal y repetirlo solo gasta cuota.

`timezone=auto` etiqueta toda la serie con un offset fijo y no aplica el horario de verano. `SCHEDULED_DEPARTURE` sí es la hora de reloj del aeropuerto. Si se guardara la etiqueta de la API, en verano la salida de las 8 no coincidiría con la fila de las 8. `_local_time` toma el timestamp sin zona, le resta `utc_offset_seconds` y lo pasa a la zona `timezone` de la respuesta. Se usa timestamp sin zona para no depender de la zona de la sesión de Spark. `hourly_rows` abre el JSON y aplica esa conversión. `_request_range` pide un día antes y un día después del rango de salidas de ese aeropuerto: sin ese margen, la primera hora de reloj del verano queda etiquetada en el día anterior y no viene en la respuesta.

De esa serie no se guarda el año completo ni cada hora. Guardar las 8760 horas de cada aeropuerto inflaría la tabla con horas en las que no sale ningún vuelo, y unir cada vuelo con su minuto exacto tampoco era el corte que queríamos usar. `departure_hours` se queda con las 00, 06, 12 y 18, y solo si en ese bloque hay al menos una salida. `departure_slot` (`commons/flights.py`) baja la salida al inicio del bloque: 07 queda en 06. `slot_hour` es la misma cuenta en Python, para el test. La fecha la arma `flight_date`, la misma que usan los feriados, para que las dos fuentes hablen de los mismos días. El JSON crudo queda en `weather_raw`: si hay que cambiar el corte de 6 horas, se rearma `weather_hourly` sin volver a la API.

El 1 de noviembre de 2015 la 01:00 local ocurre dos veces, porque termina el horario de verano. Esa hora no es una de las cuatro marcas, así que no entra. Si alguna de las marcas apareciera dos veces, `departure_hours` se queda con la primera según el `time` de la API, para que aeropuerto más hora local sea único.

`weather_hourly` queda con `local_time` (hora de reloj del bloque), `time` (etiqueta de la API) y las seis variables tal como llegan. Cada corrida vuelve a pedir los 50, porque un full load que reutilizara el clima viejo no se podría comparar con una corrida hecha con otra regla.

## Por qué los feriados se filtran por los vuelos

Notebook `bronze/ingest_holidays.py`. Es la fuente opcional F3. Sirve para marcar el calendario y, más adelante, una predictora. Un feriado de un día sin vuelos no se puede unir con nada y solo ensuciaría el join.

`load_holidays` pide un año por llamada. Para este trabajo el rango es 2015 y la URL es una sola: `https://date.nager.at/api/v3/PublicHolidays/2015/US`. `flights_in_range` y `flight_date` (`commons/flights.py`) arman el conjunto de fechas que sí tienen vuelos. `fetch` trae el JSON y se descarta lo que cae afuera. Los campos no se renombran: si Bronze decidiera acá cuál feriado es nacional, Silver no podría revisar el campo `global` de la API. La respuesta completa queda en `ingestion_log.raw_response` para rearmar la tabla sin otra llamada. Una misma fecha puede tener varias filas, porque un feriado federal y uno estatal conviven. Separarlos es trabajo de Silver.

## Qué queda escrito

Todo en `{catalog}.bronze`. Los CSV agregan `_source_file`, `_batch_id` y `_ingested_at`. Las tablas de API llevan `_source_url` en lugar de `_source_file`, porque no salieron de un archivo del volume.

- `airlines`, `airports`, `flights`: overwrite completo del archivo.
- `weather_raw`: una fila por aeropuerto pedido, con la URL y el JSON crudo.
- `weather_hourly`: una fila por aeropuerto de origen y bloque de 6 horas (00, 06, 12 o 18) con al menos una salida.
- `holidays`: una fila por feriado cuya fecha aparece en `flights`.
- `ingestion_log`: append. Tabla destino, origen, tiempos, lote, filas escritas, filas rechazadas y si falló.
- `ingestion_rejects`: reemplazo por tabla destino. Líneas de CSV mal formadas, o el error si la carga falló.

Si falta un archivo o una llamada falla después de los reintentos, el notebook registra el rechazo y falla. Seguir con Silver encima de un Bronze incompleto publicaría un dato que parece completo.

## Pruebas

El enunciado pide pruebas de la transformación y deja el alcance al grupo. El ranking de los 50 orígenes es la regla que decide a quién se le gasta la cuota, y no necesita Spark. Está en `select_top_origins`, `tests/test_airports.py`, y se corre con `pytest`.

Silver y Gold están en `layers/silver.md` y `layers/gold.md`. Gold lee Silver, no Bronze, para no volver a interpretar el CSV cada vez que se arma una pregunta.
