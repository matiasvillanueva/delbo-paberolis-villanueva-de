# Bronze

Bronze es la copia de lo que llegó, sin arreglarlo. Si mañana cambia una regla de Silver, la fuente sigue acá y no hay que volver a bajar Kaggle ni llamar otra vez a la API.

El catálogo es `delbo-paberolis-villanueva-de`. El volume `bronze.csv` es la carpeta de los tres archivos, vista desde Databricks:

- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airlines.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/airports.csv`
- `/Volumes/delbo-paberolis-villanueva-de/bronze/csv/flights.csv` (~592 MB, 5.819.079 filas)

Clima y feriados necesitan saber qué aeropuertos tuvieron vuelos y qué días existen. Primero entran los CSV. Después las dos APIs leen esas tablas.

```mermaid
flowchart LR
  csvVol[volume bronze.csv]
  nb1[ingest_flights]
  flights[airlines airports flights]
  nb2[ingest_weather]
  nb3[ingest_holidays]
  meteo[Open-Meteo]
  nager[Nager.Date]
  raw[weather_raw]
  hol[holidays]
  csvVol --> nb1 --> flights
  flights --> nb2
  flights --> nb3
  meteo --> nb2 --> raw
  nager --> nb3 --> hol
```

## Cómo llegan los tres CSV

`airlines.csv` es el catálogo de compañías. Una fila es un código y un nombre:

```text
IATA_CODE,AIRLINE
DL,Delta Air Lines Inc.
```

`airports.csv` es el catálogo de aeropuertos. Una fila trae el código IATA, el nombre, la ciudad y la coordenada. Atlanta viene así:

```text
IATA_CODE,AIRPORT,CITY,STATE,COUNTRY,LATITUDE,LONGITUDE
ATL,Hartsfield-Jackson Atlanta International Airport,Atlanta,GA,USA,33.640444,-84.426666
```

ECP, PBG y UST están en ese archivo y traen la latitud y la longitud vacías. Son tres de los 322 aeropuertos.

`flights.csv` es un vuelo por línea. Las columnas llegan con el nombre de Kaggle. Una fila tiene esta forma. Los valores de abajo sirven para leer las columnas: no son una línea copiada del archivo.

```text
YEAR,MONTH,DAY,DAY_OF_WEEK,AIRLINE,FLIGHT_NUMBER,TAIL_NUMBER,ORIGIN_AIRPORT,DESTINATION_AIRPORT,SCHEDULED_DEPARTURE,SCHEDULED_ARRIVAL,SCHEDULED_TIME,DISTANCE,DEPARTURE_TIME,DEPARTURE_DELAY,CANCELLED,DIVERTED
2015,7,14,2,DL,1100,N912DL,ATL,JFK,1435,1655,140,760,1442,7,0,0
```

`1435` es las 14:35. `7` en `DEPARTURE_DELAY` son siete minutos de demora. `CANCELLED` y `DIVERTED` valen `0` o `1`, todavía como texto.

En octubre el mismo archivo cambia de código. Origen y destino dejan de ser `ATL` y pasan a ser el id numérico del BTS. Una fila de ese mes trae, en esas dos columnas, un número:

```text
2015,10,3,6,DL,1100,N912DL,10397,12478,1435,1655,...
```

`airports.csv` solo conoce IATA, así que `10397` no se puede unir con Atlanta ni pedir clima por su coordenada. Son 486.165 vuelos.

## El año ya cerró

2015 no recibe un archivo nuevo cada día. Un watermark no tiene nada que recordar: no hay una fecha "hasta acá ya cargué". Si cada corrida agregara filas, la segunda pasada duplicaría los 5,8 millones.

Cada corrida vuelve a leer la fuente y reemplaza la tabla. `overwrite` (`commons/tables.py`) escribe recién cuando el dataframe ya está armado, con `overwriteSchema`. Si la lectura falla antes de escribir, el snapshot anterior sigue ahí. Un año cerrado se puede releer entero. Reemplazar después de leer bien evita dejar la tabla a medias y evita duplicar.

## Hay que saber qué corrida escribió qué

Dos corridas pueden pisarse. Si una falla y el log dice que salió bien, Silver publica un dato que parece completo.

`resolve_batch_id` (`commons/batch.py`) usa el widget y, si viene vacío, el timestamp UTC. `with_batch` agrega `_batch_id` y `_ingested_at`. `audited_load` (`commons/audit.py`) envuelve la escritura. Si termina, agrega una fila a `ingestion_log` con estado `ok`. Si falla o se cancela, deja el error en el log y en `ingestion_rejects` y vuelve a lanzar la excepción: el notebook queda en rojo. Captura `BaseException` porque una cancelación no es un `Exception` común. Los rechazos de esa tabla se reemplazan en cada corrida, así una corrida limpia no sigue mostrando las líneas malas de la anterior.

El log tiene que decir la verdad de esta corrida. Los controles de negocio (clave duplicada, aeropuerto desconocido) se miran en Silver. Mezclarlos acá haría que octubre, que es un dato de la fuente, se vea igual que un CSV roto.

## Octubre se copia como llegó

Traducir `10397` a `ATL` en la copia escondería la regla. El mapa de ids del BTS no vino en las tres fuentes. `bronze/ingest_flights.py` guarda las columnas como texto, con el nombre de origen. No se castea, no se renombra y no se traduce el número. Los 486.165 vuelos entran igual que el resto. El día que aparezca el mapa, Silver puede aplicarlo sin volver a bajar Kaggle. Tirar octubre acá borraría un mes del archivo y Gold ya no podría contarlo.

## Una línea rota no puede desaparecer

Un CSV truncado puede traer una línea con menos columnas que el encabezado. Si Spark la traga o la tira en silencio, no se sabe si el archivo vino incompleto.

`load_csv` lee el encabezado y arma un esquema de strings más `_corrupt_record`. La línea que no cierra con el encabezado no entra a la tabla: va a `ingestion_rejects` con la línea cruda. El resto se escribe con `_source_file`. La tabla queda usable y la línea mala queda a la vista.

## Tres aeropuertos no tienen coordenada

ECP, PBG y UST no traen latitud ni longitud. La API de clima no tiene a dónde ir. Siguen en `airports`. No se les pide clima. No se les inventa un cero: un cero sería un punto en el Atlántico. Son aeropuertos del catálogo. Borrarlos haría que un vuelo que los usa como destino parezca un aeropuerto desconocido.

## El clima se pide solo para 50 orígenes

El enunciado pide el clima de los 50 aeropuertos de origen con más vuelos, para no gastar la cuota de Open-Meteo. Pedir por vuelo o por hora repetiría la misma serie miles de veces. Un id de octubre y un aeropuerto sin coordenada no se pueden consultar.

`bronze/ingest_weather.py` corre después de los CSV. `top_origins` agrupa `flights` por `ORIGIN_AIRPORT`. `coordinates_by_code` se queda con los que tienen latitud y longitud. `select_top_origins` ordena por cantidad de vuelos y, en empate, por código. El default de `top_n` es 50. Hay una llamada por aeropuerto a `https://archive-api.open-meteo.com/v1/archive`, con `timezone=auto` y las variables `temperature_2m`, `precipitation`, `snowfall`, `wind_speed_10m`, `wind_gusts_10m`, `cloud_cover`.

Para Atlanta, un recorte de la llamada es:

```text
https://archive-api.open-meteo.com/v1/archive?latitude=33.64&longitude=-84.43&start_date=2015-01-01&end_date=2015-12-31&hourly=temperature_2m,precipitation,snowfall,wind_speed_10m,wind_gusts_10m,cloud_cover&timezone=auto
```

La respuesta es un JSON. Lo que importa para Silver es la zona, el desfase y seis arreglos de la misma longitud, uno por hora. Este recorte muestra esa forma, con dos horas de ejemplo:

```json
{
  "timezone": "America/New_York",
  "utc_offset_seconds": -18000,
  "hourly": {
    "time": ["2015-07-14T14:00", "2015-07-14T15:00"],
    "temperature_2m": [28.4, 29.1],
    "precipitation": [0.0, 1.2],
    "snowfall": [0.0, 0.0],
    "wind_speed_10m": [15.3, 16.0],
    "wind_gusts_10m": [28.0, 30.4],
    "cloud_cover": [40, 55]
  }
}
```

`precipitation` y `snowfall` son la suma de la hora anterior a esa marca: el `1.2` de las 15:00 es lo caído entre las 14:00 y las 15:00. `utc_offset_seconds` es un desfase fijo. En verano, Estados Unidos adelanta el reloj y este campo no lo refleja. La salida del vuelo sí es la hora del reloj del aeropuerto.

La respuesta entera queda en `weather_raw`: una fila por aeropuerto, con la URL y el JSON. Esta capa no abre el JSON y no arma la hora. Los ids de octubre y ECP, PBG y UST caen del ranking porque no tienen coordenada en `airports`. No ocupan uno de los 50 lugares.

El recorte es el de la consigna. El desempate por código hace que dos corridas elijan los mismos aeropuertos. Guardar el JSON tal cual permite que Silver cambie el corte de hora sin volver a pagar la API. La función de ranking no usa Spark y está en `tests/test_airports.py`.

## La cuota y el margen de un día

El plan gratuito mide peso, no cantidad de requests: 600 por minuto, 5.000 por hora, 10.000 por día. La fórmula de Open-Meteo de 2023 (días / 14 por variables / 10) pudo cambiar. `call_weight` la usa como techo, con piso 1. Seis variables y un año pesan cerca de 15,7. Cincuenta aeropuertos, cerca de 790 de las 10.000 diarias. `require_daily_budget` corta antes de llamar si el plan pasa las 10.000. `seconds_between_calls` espera unos 1,6 segundos entre llamadas para no pasar las 600 por minuto. `seconds_until_hour_allows` duerme si la hora en curso no da; con 50 aeropuertos no hace falta. `fetch` (`commons/http.py`) reintenta hasta 4 veces ante HTTP 429, errores 5xx y fallas de red. Otro 4xx no se reintenta.

`_request_range` pide un día antes y un día después del rango de salidas de ese aeropuerto. El motivo es el desfase fijo: en verano, la primera hora de reloj queda etiquetada en el día anterior, y sin ese margen el JSON no traería esa hora. El margen no transforma el dato. La conversión a hora de reloj la hace Silver. Cada corrida vuelve a pedir los 50. Reusar el JSON viejo mezclaría una corrida hecha con otra lista de aeropuertos.

## Los feriados de un día sin vuelos no sirven

Nager.Date devuelve, en la misma respuesta, el feriado nacional y el de un estado. Una llamada, `https://date.nager.at/api/v3/PublicHolidays/2015/US`, trae un arreglo. Un feriado nacional se ve así:

```json
{
  "date": "2015-01-01",
  "localName": "New Year's Day",
  "name": "New Year's Day",
  "countryCode": "US",
  "fixed": false,
  "global": true,
  "counties": null,
  "types": ["Public"]
}
```

`global: true` significa que es de todo el país. Un feriado de un estado trae `global: false` y la lista de condados en `counties`. Decidir acá cuál es nacional escondería ese campo. Bronze copia los campos con el nombre de la API.

`flights_in_range` y `flight_date` (`commons/flights.py`) arman las fechas que sí tienen vuelos, y se descarta el resto: un feriado de un día sin vuelos no se puede unir con nada. La respuesta completa queda en `ingestion_log.raw_response`. Una misma fecha puede tener varias filas. Silver copia `global` a `is_federal`.

## Qué queda escrito

Todo en `delbo-paberolis-villanueva-de.bronze`. Los CSV agregan `_source_file`, `_batch_id` y `_ingested_at`. Las tablas de API llevan `_source_url`.

- `airlines`, `airports`, `flights`: el archivo, en texto.
- `weather_raw`: una fila por aeropuerto de los 50, con la URL y el JSON de la serie horaria entera.
- `holidays`: una fila por feriado cuya fecha aparece en `flights`.
- `ingestion_log`: se agrega. Tabla destino, origen, tiempos, lote, filas, rechazos y si falló.
- `ingestion_rejects`: se reemplaza por tabla. La línea de CSV mal formada, o el error si la carga falló.

Si falta un archivo o una llamada falla después de los reintentos, el notebook registra el rechazo y falla.

Defaults de vuelos: `catalog` = `delbo-paberolis-villanueva-de`, `volume_path` = `/Volumes/delbo-paberolis-villanueva-de/bronze/csv`. Clima y feriados usan `2015-01-01` a `2015-12-31`. Clima usa `top_n` = 50.

Silver y Gold están en `layers/silver.md` y `layers/gold.md`. Gold lee Silver, no Bronze.
