# Silver

Bronze guarda el archivo y el JSON. Silver es la fila que Gold puede unir: tipos, nombres de negocio y una hora que el vuelo y el clima comparten. Gold no lee Bronze.

Todo está en `silver/build_silver.py`. Corre después de los tres notebooks de Bronze, en `delbo-paberolis-villanueva-de`. Primero aerolíneas, aeropuertos, feriados y clima. Después los vuelos, contra los dataframes de aeropuertos y de feriados ya conformados: si se escribieran antes, el join leería la tabla vieja. Al final, los controles, sobre lo que quedó escrito.

## La fila de Silver, con el mismo vuelo

El ejemplo de Bronze era `DL` `1100`, de `ATL` a `JFK`, el 14 de julio de 2015, salida `1435`. En `silver.flights` esa misma fila queda así:

```text
flight_date            2015-07-14
airline_code           DL
flight_number          1100
origin_airport_code    ATL
destination_airport_code JFK
origin_airport_raw     ATL
destination_airport_raw JFK
origin_state_holiday   false
scheduled_departure    1435
scheduled_departure_hour    14
scheduled_departure_minute  35
departure_local_time   2015-07-14T14:00
departure_delay_minutes 7
is_cancelled           false
is_diverted            false
```

`departure_local_time` baja los minutos a la hora en punto. El clima que le corresponde está en `silver.weather_hourly`, una fila por aeropuerto y hora de reloj:

```text
airport_code         ATL
weather_local_time   2015-07-14T14:00
temperature_c        28.4
precipitation_mm     0.0
snowfall_cm          0.0
wind_speed_kmh       15.3
wind_gusts_kmh       28.0
cloud_cover_pct      40
```

El encuentro es ese par: origen IATA más `departure_local_time` = `weather_local_time`. El vuelo de las 14:35 en ATL busca la fila de ATL a las 14:00. `precipitation_mm` de esa fila es lo caído entre las 13:00 y las 14:00, porque así lo define Open-Meteo. Usar las 15:00 metería la hora siguiente a la salida. Usar las 14:35 no existe en la serie: la API viene en punto.

La misma fila en octubre trae `origin_airport_raw` = `10397` y `origin_airport_code` nulo. No entra al encuentro: no hay IATA para buscar clima. Un origen fuera de los 50 tampoco: Bronze no pidió esa serie.

`flights` tiene los 5.819.079 vuelos programados, con cancelados, desviados y octubre. `weather_hourly` tiene cerca de 438.000 filas: 50 aeropuertos por las horas del año.

Gold tiene que poder unir sin interpretar el CSV ni el JSON. Si Silver dejara el clima en el texto de la API, cada pregunta volvería a resolver el horario de verano. Si dejara octubre traducido a un IATA inventado, el join parecería cerrado y no se podría auditar. El JSON de Bronze sigue entero. Esta forma de cortar se puede cambiar reabriendo `weather_raw`, sin otra llamada.

## No se tira ningún vuelo

La tabla de hechos pide el vuelo programado, haya llegado o no. Si Silver borrara cancelados, desviados u octubre, Gold perdería ese grano y la pérdida ya no se vería.

`conform_flights` no filtra. Conserva la operación real, el estado y las causas de demora. `is_cancelled` e `is_diverted` comparan el texto `"1"`, porque en Bronze todo sigue siendo string. Demoras y duraciones pasan a entero. Silver es la visión completa. Gold decide qué columnas pueden salir hacia una predictora.

## Octubre no se traduce

Los 486.165 vuelos de octubre traen origen y destino como id numérico del BTS. El resto del año trae IATA. `airports` solo tiene IATA. El mapa de ids no vino en las fuentes.

`conform_flights` hace un left join contra los aeropuertos ya conformados. Si `ORIGIN_AIRPORT` no está en el catálogo, `origin_airport_code` queda nulo y el número sigue en `origin_airport_raw`. Lo mismo para el destino. El vuelo sigue en la tabla. Inventar una equivalencia dejaría un join que nadie puede auditar. Tirar el mes escondería 486.165 vuelos.

## La clave necesita el destino crudo

Fecha, aerolínea, número, origen y salida programada no alcanzan: hay dos vuelos distintos que comparten esos campos y se separan por el destino. En octubre los códigos tipados son nulos, así que dos vuelos de ese mes con el mismo número quedarían iguales si la clave usara las columnas tipadas.

La clave es `flight_date`, `airline_code`, `flight_number`, `origin_airport_raw`, `destination_airport_raw` y `scheduled_departure`. No se materializa como columna. Vive en `FLIGHT_KEY`, que usan los controles. Gold la vuelve a usar para numerar `flight_sk`. Con el destino crudo, octubre sigue siendo identificable.

## 2400 es medianoche

En el archivo de Kaggle la salida puede venir como `2400`. Eso es medianoche, no las 24. El clima tiene horas de 0 a 23. Buscar `T24:00` no encuentra fila y el vuelo se queda sin clima por un formato.

`scheduled_hour` y `scheduled_minute` pasan `2400` a hora 0 y minuto 0. Están en `tests/test_gold_rules.py`. `conform_flights` hace lo mismo. En el volume cargado el máximo es `2359` y el mínimo `0001`: el `2400` no apareció en esta extracción. La regla queda igual, para el día que el valor llegue.

## El clima es una hora de reloj, no la etiqueta de la API

`timezone=auto` etiqueta la serie con un desfase fijo y no aplica el horario de verano. En el JSON de Atlanta, `utc_offset_seconds` vale `-18000` todo el año: cinco horas detrás de UTC. En verano el reloj de Atlanta está a cuatro horas. La salida programada sí es la hora del reloj del aeropuerto. Cruzarlas directo corre el clima una hora durante los meses de verano. El 8 de marzo, en los aeropuertos con horario de verano, el día tiene 23 horas. El 1 de noviembre la 01:00 ocurre dos veces.

`hourly_rows` abre el JSON de `weather_raw`. `_local_time` toma el timestamp sin zona, le resta `utc_offset_seconds` y lo pasa a la zona `timezone` de la respuesta. `unique_local_hours` deja una fila por aeropuerto y hora de reloj. Si la misma hora local aparece dos veces, se conserva la primera según el `time` de la API. Así aeropuerto más hora es único. Para 50 aeropuertos y un año son cerca de 438.000 filas.

## La precipitación es la de la hora anterior

Open-Meteo define `precipitation` y `snowfall` como lo acumulado en la hora anterior a la marca. En el ejemplo, el `1.2` de las 15:00 es lo caído entre las 14:00 y las 15:00. Correr el número una hora sería otra definición. Usar la hora siguiente a la salida metería información que todavía no había ocurrido.

El vuelo usa la marca de su hora en punto. `conform_weather` cambia los nombres (`precipitation_mm`, `snowfall_cm`) y no desplaza los valores. La fila de las 14:00 ya ocurrió cuando el avión de las 14:35 sale.

## ECP, PBG y UST siguen en el catálogo

Esos tres aeropuertos no tienen coordenada, así que Bronze no les pidió clima. Un cast de latitud vacía a cero los pondría en el Atlántico.

`conform_airports` deja una fila por aeropuerto. La de Atlanta queda con latitud y longitud en double. La de ECP queda con las dos en nulo:

```text
airport_code  ECP
airport_name  Northwest Florida Beaches International Airport
latitude      null
longitude     null
```

`conform_airlines` deja una fila por aerolínea: `airline_code` `DL`, `airline_name` `Delta Air Lines Inc.`. Borrar ECP haría que un vuelo que lo usa como destino parezca un código desconocido, igual que octubre.

## El feriado de un estado no es feriado del país

Nager.Date mezcla en la misma respuesta el feriado nacional y el de un estado. El 1 de enero viene con `global: true`. Un feriado estatal viene con `global: false`.

`conform_holidays` castea la fecha, copia `global` a `is_federal` y deja en `states` dónde rige el feriado. Nager.Date llama `counties` a ese campo, pero trae estados: `US-NC` pasa a `NC`, el formato de `airports.state`. El Año Nuevo queda así:

```text
holiday_date  2015-01-01
local_name    New Year's Day
name          New Year's Day
country_code  US
is_federal    true
states        null
```

El feriado estatal se queda en la tabla, con el flag en falso, sus estados y su tipo. El Good Friday, que es feriado público en diez estados:

```text
holiday_date  2015-04-03
local_name    Good Friday
is_federal    false
states        [CT, DE, HI, IN, KY, LA, NC, ND, NJ, TN]
types         [Public]
```

Gold filtra por `is_federal` para el calendario nacional y no tiene que volver a interpretar el JSON.

## El feriado público estatal marca al vuelo que sale de ese estado

El atraso de salida ocurre en el origen. Un feriado de Carolina del Norte no dice nada de un vuelo que sale de Atlanta, así que el dato no puede vivir en la fecha: depende del día y del estado del aeropuerto de origen.

`conform_flights` cruza el estado del origen con los feriados estatales de tipo `Public` de esa fecha y deja `origin_state_holiday`. El vuelo que sale de Charlotte (`CLT`, Carolina del Norte) el 3 de abril queda en verdadero. El de `ATL` del ejemplo, en falso. El destino no se marca. Las claves de fecha y estado se deduplican antes del join: si un estado tuviera dos feriados el mismo día, el vuelo se duplicaría.

Solo cuenta el feriado público. Nager.Date publica también como estatal una conmemoración (Lincoln's Birthday, `Observance`), un feriado opcional (el Good Friday de Texas, `Optional`) y uno escolar y de oficinas públicas (Truman Day en Misuri). Prenderlos mezclaría en el mismo flag un día no laborable con uno que no lo es. El vuelo que sale de Dallas el 3 de abril queda en falso. Esos feriados siguen en `holidays`, con su tipo en `types`.

Octubre queda en falso: el origen es un id numérico y no hay estado contra el cual cruzar. El 12 de octubre es Columbus Day en 33 estados e Indigenous Peoples' Day en otros tres, y cae justo en ese mes, así que ese feriado no marca ningún vuelo. En 2015 el flag solo se prende el 3 de abril, en los diez estados del Good Friday.

## Octubre no puede frenar el job

El enunciado pide el resultado de los controles y deja al grupo cuáles detienen la corrida. Una clave nula o duplicada impediría identificar el vuelo. Un aeropuerto que no está en el catálogo, en este archivo, es octubre: 486.165 filas, y son la fuente.

`quality_results` cuenta y no borra. La clave nula mira las seis columnas de `FLIGHT_KEY`. La duplicada agrupa por esas seis y cuenta grupos con más de una fila. El tercer control suma aerolíneas que no están en `airlines` y vuelos con origen o destino nulo. `passed` es verdadero solo cuando `failed_rows` es 0. El notebook muestra la tabla y sigue.

En la corrida `20261209T220000Z` los dos primeros controles dieron 0. El tercero dio 486.165, todos los vuelos de octubre. Si ese control cortara el pipeline, Gold no se podría construir. Borrar las filas escondería el problema en vez de medirlo.

## Qué queda escrito

- `airlines`: una fila por aerolínea.
- `airports`: una fila por aeropuerto. Latitud y longitud en double. ECP, PBG y UST siguen, con coordenada nula.
- `holidays`: una fila por feriado, con `is_federal` y, si es estatal, los estados donde rige en `states`.
- `weather_hourly`: una fila por aeropuerto de los 50 y hora de reloj. La precipitación es el acumulado de la hora previa a esa marca.
- `flights`: una fila por vuelo programado. Entran cancelados, desviados y octubre. Octubre queda con el código tipado en nulo y el id en `*_raw`. `origin_state_holiday` marca el feriado público estatal del origen.
- `quality_results`: los tres controles de la corrida.
