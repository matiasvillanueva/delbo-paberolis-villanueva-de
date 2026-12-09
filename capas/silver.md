# Silver

Lee Bronze y publica la visión conformada. Un full load reemplaza las tablas. Gold no lee Bronze.

## Tablas

- `airlines`: una fila por aerolínea. Clave `airline_code`.
- `airports`: una fila por aeropuerto. Clave `airport_code`. Latitud y longitud en double.
- `flights`: una fila por vuelo programado, incluidos cancelados y desviados. La clave natural es fecha + aerolínea + número + origen crudo + destino crudo + salida programada. Sin el destino, dos vuelos distintos comparten el resto de los campos.
- `weather_hourly`: una fila por aeropuerto y hora local. `precipitation_mm` y `snowfall_cm` son el acumulado de la hora previa, como lo devuelve Open-Meteo.
- `holidays`: una fila por feriado. `is_federal` es el indicador nacional de Nager.Date (`global`).
- `quality_results`: tres controles por corrida. Clave natural nula, clave natural duplicada, y aerolínea o aeropuerto sin correspondencia. Los códigos numéricos de octubre no están en `airports`, así que ese control cuenta esos vuelos y no corta la corrida.

## Aeropuertos numéricos

Desde octubre de 2015 el CSV trae el origen y el destino como id numérico. Esos vuelos siguen en `flights`, con `origin_airport_code` y `destination_airport_code` nulos y el valor original en `origin_airport_raw` y `destination_airport_raw`. No se inventa un mapa que no vino en las fuentes.

## Notebook

`silver/build_silver`. Corre después de los tres notebooks de Bronze. No pide parámetros: escribe en `delbo-paberolis-villanueva-de`.
