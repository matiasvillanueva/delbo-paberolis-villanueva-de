# Consultas de puntualidad

Las tres usan solo `fact_flights` y sus dimensiones, en el catálogo `delbo-paberolis-villanueva-de`. Se ejecutaron contra el SQL warehouse el 11 de diciembre de 2026, con el clima unido a la hora exacta de salida. La regla vigente une el vuelo con el clima de su hora de salida redondeada hacia abajo, para los 50 orígenes; estas cifras corresponden a la corrida anterior y hay que volver a publicarlas después de correr clima, Silver y Gold. La tasa de la pregunta 1 está redondeada a 4 decimales y los promedios de demora a 2, para leer el resultado. El SQL de abajo es el que queda en `gold/queries.sql`, sin redondeo.

```sql
-- Tres preguntas de puntualidad. Usan solo fact_flights y sus dimensiones.
-- Catálogo: delbo-paberolis-villanueva-de

-- 1. Tasa de llegadas demoradas 15 minutos o más, por aerolínea y mes.
--    Se calcula sobre los vuelos que llegaron: los cancelados y desviados tienen la etiqueta nula.
SELECT
  a.airline_name,
  d.month,
  avg(CASE WHEN f.is_arrival_delayed_15 THEN 1.0 ELSE 0.0 END) AS tasa_demora_15,
  count(*) AS vuelos
FROM `delbo-paberolis-villanueva-de`.gold.fact_flights f
JOIN `delbo-paberolis-villanueva-de`.gold.dim_airline a ON f.airline_sk = a.airline_sk
JOIN `delbo-paberolis-villanueva-de`.gold.dim_date d ON f.date_sk = d.date_sk
WHERE f.is_arrival_delayed_15 IS NOT NULL
GROUP BY a.airline_name, d.month
ORDER BY a.airline_name, d.month;

-- 2. Demora promedio de salida según precipitación y viento,
--    para los 10 aeropuertos de origen con más vuelos.
WITH top_origins AS (
  SELECT origin_airport_sk
  FROM `delbo-paberolis-villanueva-de`.gold.fact_flights
  GROUP BY origin_airport_sk
  ORDER BY count(*) DESC
  LIMIT 10
)
SELECT
  w.precipitation_category,
  w.wind_category,
  avg(f.departure_delay_minutes) AS retraso_promedio_salida,
  count(*) AS vuelos
FROM `delbo-paberolis-villanueva-de`.gold.fact_flights f
JOIN top_origins t ON f.origin_airport_sk = t.origin_airport_sk
JOIN `delbo-paberolis-villanueva-de`.gold.dim_weather w ON f.weather_sk = w.weather_sk
WHERE f.departure_delay_minutes IS NOT NULL
GROUP BY w.precipitation_category, w.wind_category
ORDER BY w.precipitation_category, w.wind_category;

-- 3. Las 10 rutas con mayor demora promedio de llegada, entre las que tienen al menos 1.000 vuelos.
SELECT
  o.airport_code AS origen,
  d.airport_code AS destino,
  avg(f.arrival_delay_minutes) AS retraso_promedio_llegada,
  count(*) AS vuelos
FROM `delbo-paberolis-villanueva-de`.gold.fact_flights f
JOIN `delbo-paberolis-villanueva-de`.gold.dim_airport o ON f.origin_airport_sk = o.airport_sk
JOIN `delbo-paberolis-villanueva-de`.gold.dim_airport d ON f.destination_airport_sk = d.airport_sk
WHERE f.arrival_delay_minutes IS NOT NULL
GROUP BY o.airport_code, d.airport_code
HAVING count(*) >= 1000
ORDER BY retraso_promedio_llegada DESC
LIMIT 10;
```

## 1. Tasa de llegada demorada 15 minutos o más, por aerolínea y mes

Se calcula sobre los vuelos que llegaron. Cancelados y desviados tienen `is_arrival_delayed_15` nulo y no entran. Son 162 filas: 14 aerolíneas, y US Airways Inc. solo aparece de enero a junio.

| airline_name | month | tasa_demora_15 | vuelos |
| --- | --- | --- | --- |
| Alaska Airlines Inc. | 1 | 0.1474 | 13151 |
| Alaska Airlines Inc. | 2 | 0.1374 | 12028 |
| Alaska Airlines Inc. | 3 | 0.1388 | 14196 |
| Alaska Airlines Inc. | 4 | 0.1013 | 13885 |
| Alaska Airlines Inc. | 5 | 0.1152 | 14605 |
| Alaska Airlines Inc. | 6 | 0.1203 | 14985 |
| Alaska Airlines Inc. | 7 | 0.1314 | 15731 |
| Alaska Airlines Inc. | 8 | 0.1675 | 16031 |
| Alaska Airlines Inc. | 9 | 0.1101 | 14232 |
| Alaska Airlines Inc. | 10 | 0.1143 | 14414 |
| Alaska Airlines Inc. | 11 | 0.1406 | 13871 |
| Alaska Airlines Inc. | 12 | 0.1385 | 14310 |
| American Airlines Inc. | 1 | 0.2212 | 43074 |
| American Airlines Inc. | 2 | 0.2132 | 37180 |
| American Airlines Inc. | 3 | 0.2197 | 44440 |
| American Airlines Inc. | 4 | 0.1977 | 44179 |
| American Airlines Inc. | 5 | 0.1976 | 43611 |
| American Airlines Inc. | 6 | 0.2249 | 43614 |
| American Airlines Inc. | 7 | 0.1919 | 80650 |
| American Airlines Inc. | 8 | 0.1836 | 78708 |
| American Airlines Inc. | 9 | 0.1382 | 72888 |
| American Airlines Inc. | 10 | 0.1333 | 76381 |
| American Airlines Inc. | 11 | 0.1546 | 73132 |
| American Airlines Inc. | 12 | 0.1920 | 75078 |
| American Eagle Airlines Inc. | 1 | 0.3445 | 27568 |
| American Eagle Airlines Inc. | 2 | 0.3751 | 22992 |
| American Eagle Airlines Inc. | 3 | 0.2678 | 26062 |
| American Eagle Airlines Inc. | 4 | 0.2001 | 24728 |
| American Eagle Airlines Inc. | 5 | 0.1968 | 24405 |
| American Eagle Airlines Inc. | 6 | 0.2566 | 23991 |
| American Eagle Airlines Inc. | 7 | 0.1906 | 24047 |
| American Eagle Airlines Inc. | 8 | 0.1687 | 23116 |
| American Eagle Airlines Inc. | 9 | 0.1367 | 20799 |
| American Eagle Airlines Inc. | 10 | 0.1056 | 21661 |
| American Eagle Airlines Inc. | 11 | 0.1400 | 19331 |
| American Eagle Airlines Inc. | 12 | 0.1602 | 20091 |
| Atlantic Southeast Airlines | 1 | 0.2286 | 48084 |
| Atlantic Southeast Airlines | 2 | 0.2510 | 42005 |
| Atlantic Southeast Airlines | 3 | 0.2042 | 51875 |
| Atlantic Southeast Airlines | 4 | 0.1787 | 48135 |
| Atlantic Southeast Airlines | 5 | 0.2029 | 47938 |
| Atlantic Southeast Airlines | 6 | 0.2652 | 47154 |
| Atlantic Southeast Airlines | 7 | 0.1957 | 49321 |
| Atlantic Southeast Airlines | 8 | 0.1771 | 47668 |
| Atlantic Southeast Airlines | 9 | 0.1351 | 43367 |
| Atlantic Southeast Airlines | 10 | 0.1486 | 45131 |
| Atlantic Southeast Airlines | 11 | 0.1744 | 41644 |
| Atlantic Southeast Airlines | 12 | 0.1956 | 42430 |
| Delta Air Lines Inc. | 1 | 0.1286 | 63676 |
| Delta Air Lines Inc. | 2 | 0.1961 | 59070 |
| Delta Air Lines Inc. | 3 | 0.1528 | 73507 |
| Delta Air Lines Inc. | 4 | 0.1282 | 71896 |
| Delta Air Lines Inc. | 5 | 0.1244 | 74471 |
| Delta Air Lines Inc. | 6 | 0.1732 | 76760 |
| Delta Air Lines Inc. | 7 | 0.1539 | 80386 |
| Delta Air Lines Inc. | 8 | 0.1425 | 80675 |
| Delta Air Lines Inc. | 9 | 0.0933 | 71950 |
| Delta Air Lines Inc. | 10 | 0.0779 | 75458 |
| Delta Air Lines Inc. | 11 | 0.1042 | 72138 |
| Delta Air Lines Inc. | 12 | 0.1603 | 70288 |
| Frontier Airlines Inc. | 1 | 0.3194 | 6735 |
| Frontier Airlines Inc. | 2 | 0.3996 | 5691 |
| Frontier Airlines Inc. | 3 | 0.3416 | 6880 |
| Frontier Airlines Inc. | 4 | 0.2690 | 7092 |
| Frontier Airlines Inc. | 5 | 0.2648 | 8075 |
| Frontier Airlines Inc. | 6 | 0.3169 | 7814 |
| Frontier Airlines Inc. | 7 | 0.2817 | 8038 |
| Frontier Airlines Inc. | 8 | 0.2257 | 8103 |
| Frontier Airlines Inc. | 9 | 0.1394 | 7846 |
| Frontier Airlines Inc. | 10 | 0.1468 | 8085 |
| Frontier Airlines Inc. | 11 | 0.2554 | 7713 |
| Frontier Airlines Inc. | 12 | 0.2406 | 8018 |
| Hawaiian Airlines Inc. | 1 | 0.1406 | 6408 |
| Hawaiian Airlines Inc. | 2 | 0.1769 | 5773 |
| Hawaiian Airlines Inc. | 3 | 0.1239 | 6294 |
| Hawaiian Airlines Inc. | 4 | 0.0709 | 6079 |
| Hawaiian Airlines Inc. | 5 | 0.0891 | 6418 |
| Hawaiian Airlines Inc. | 6 | 0.0926 | 6663 |
| Hawaiian Airlines Inc. | 7 | 0.1117 | 6936 |
| Hawaiian Airlines Inc. | 8 | 0.1787 | 6850 |
| Hawaiian Airlines Inc. | 9 | 0.1546 | 6127 |
| Hawaiian Airlines Inc. | 10 | 0.0903 | 6226 |
| Hawaiian Airlines Inc. | 11 | 0.0589 | 6012 |
| Hawaiian Airlines Inc. | 12 | 0.0694 | 6255 |
| JetBlue Airways | 1 | 0.2414 | 20482 |
| JetBlue Airways | 2 | 0.3581 | 18383 |
| JetBlue Airways | 3 | 0.2663 | 22027 |
| JetBlue Airways | 4 | 0.1885 | 21815 |
| JetBlue Airways | 5 | 0.1486 | 22352 |
| JetBlue Airways | 6 | 0.2078 | 22246 |
| JetBlue Airways | 7 | 0.2256 | 23747 |
| JetBlue Airways | 8 | 0.2500 | 23506 |
| JetBlue Airways | 9 | 0.1957 | 21007 |
| JetBlue Airways | 10 | 0.1847 | 21738 |
| JetBlue Airways | 11 | 0.1641 | 21542 |
| JetBlue Airways | 12 | 0.2945 | 23197 |
| Skywest Airlines Inc. | 1 | 0.2434 | 46655 |
| Skywest Airlines Inc. | 2 | 0.2327 | 42449 |
| Skywest Airlines Inc. | 3 | 0.1644 | 49435 |
| Skywest Airlines Inc. | 4 | 0.1545 | 48495 |
| Skywest Airlines Inc. | 5 | 0.1668 | 49128 |
| Skywest Airlines Inc. | 6 | 0.2077 | 49058 |
| Skywest Airlines Inc. | 7 | 0.1980 | 51658 |
| Skywest Airlines Inc. | 8 | 0.1877 | 51786 |
| Skywest Airlines Inc. | 9 | 0.1392 | 47207 |
| Skywest Airlines Inc. | 10 | 0.1370 | 48486 |
| Skywest Airlines Inc. | 11 | 0.1748 | 46473 |
| Skywest Airlines Inc. | 12 | 0.2453 | 45984 |
| Southwest Airlines Co. | 1 | 0.1931 | 98060 |
| Southwest Airlines Co. | 2 | 0.1921 | 86544 |
| Southwest Airlines Co. | 3 | 0.1817 | 106854 |
| Southwest Airlines Co. | 4 | 0.1753 | 105520 |
| Southwest Airlines Co. | 5 | 0.2042 | 106330 |
| Southwest Airlines Co. | 6 | 0.2584 | 107376 |
| Southwest Airlines Co. | 7 | 0.2565 | 112411 |
| Southwest Airlines Co. | 8 | 0.1940 | 106687 |
| Southwest Airlines Co. | 9 | 0.1177 | 100119 |
| Southwest Airlines Co. | 10 | 0.1197 | 104053 |
| Southwest Airlines Co. | 11 | 0.1573 | 102880 |
| Southwest Airlines Co. | 12 | 0.2249 | 105569 |
| Spirit Air Lines | 1 | 0.2718 | 8632 |
| Spirit Air Lines | 2 | 0.3284 | 7813 |
| Spirit Air Lines | 3 | 0.2491 | 9254 |
| Spirit Air Lines | 4 | 0.2465 | 9415 |
| Spirit Air Lines | 5 | 0.3722 | 9800 |
| Spirit Air Lines | 6 | 0.4739 | 9325 |
| Spirit Air Lines | 7 | 0.3032 | 10202 |
| Spirit Air Lines | 8 | 0.3507 | 10227 |
| Spirit Air Lines | 9 | 0.2265 | 9868 |
| Spirit Air Lines | 10 | 0.2138 | 10134 |
| Spirit Air Lines | 11 | 0.2385 | 10050 |
| Spirit Air Lines | 12 | 0.2995 | 10473 |
| US Airways Inc. | 1 | 0.1854 | 32478 |
| US Airways Inc. | 2 | 0.2306 | 28509 |
| US Airways Inc. | 3 | 0.1884 | 33647 |
| US Airways Inc. | 4 | 0.1779 | 32251 |
| US Airways Inc. | 5 | 0.1473 | 33449 |
| US Airways Inc. | 6 | 0.2051 | 33889 |
| United Air Lines Inc. | 1 | 0.2249 | 37363 |
| United Air Lines Inc. | 2 | 0.2414 | 35172 |
| United Air Lines Inc. | 3 | 0.2050 | 42871 |
| United Air Lines Inc. | 4 | 0.1969 | 40865 |
| United Air Lines Inc. | 5 | 0.2240 | 43864 |
| United Air Lines Inc. | 6 | 0.3167 | 44745 |
| United Air Lines Inc. | 7 | 0.2549 | 45873 |
| United Air Lines Inc. | 8 | 0.2032 | 44941 |
| United Air Lines Inc. | 9 | 0.1341 | 41602 |
| United Air Lines Inc. | 10 | 0.1195 | 45676 |
| United Air Lines Inc. | 11 | 0.1525 | 42236 |
| United Air Lines Inc. | 12 | 0.2043 | 42554 |
| Virgin America | 1 | 0.1627 | 4647 |
| Virgin America | 2 | 0.2070 | 4054 |
| Virgin America | 3 | 0.1983 | 4796 |
| Virgin America | 4 | 0.1618 | 4896 |
| Virgin America | 5 | 0.2341 | 5195 |
| Virgin America | 6 | 0.1898 | 5227 |
| Virgin America | 7 | 0.2277 | 5384 |
| Virgin America | 8 | 0.1896 | 5658 |
| Virgin America | 9 | 0.1336 | 5141 |
| Virgin America | 10 | 0.1625 | 5435 |
| Virgin America | 11 | 0.1544 | 5345 |
| Virgin America | 12 | 0.2812 | 5470 |

## 2. Demora promedio de salida según precipitación y viento

Solo los 10 aeropuertos de origen con más vuelos, y solo vuelos que salieron. `sin_dato` son los orígenes de ese top 10 que no tienen clima en esa hora.

| precipitation_category | wind_category | retraso_promedio_salida | vuelos |
| --- | --- | --- | --- |
| intensa | brisa | 30.35 | 1002 |
| intensa | calmo | 57.94 | 267 |
| intensa | fuerte | 39.84 | 76 |
| leve | brisa | 21.42 | 76849 |
| leve | calmo | 20.42 | 91324 |
| leve | fuerte | 44.21 | 2414 |
| moderada | brisa | 36.04 | 7146 |
| moderada | calmo | 37.74 | 5638 |
| moderada | fuerte | 86.31 | 497 |
| sin_dato | sin_dato | 4.98 | 483826 |
| sin_precipitacion | brisa | 11.07 | 463024 |
| sin_precipitacion | calmo | 9.35 | 1156997 |
| sin_precipitacion | fuerte | 14.47 | 6115 |

## 3. Las 10 rutas con mayor demora promedio de llegada

Rutas con al menos 1.000 vuelos que llegaron, ordenadas por demora promedio de llegada.

| origen | destino | retraso_promedio_llegada | vuelos |
| --- | --- | --- | --- |
| DFW | TYS | 18.5 | 1576 |
| ORD | DEN | 18.14 | 5517 |
| RIC | LGA | 17.89 | 1283 |
| SBN | ORD | 17.29 | 1085 |
| RDU | LGA | 17.2 | 1677 |
| IAH | LAX | 16.74 | 4388 |
| TYS | DFW | 16.62 | 1565 |
| ORD | EWR | 16.05 | 3751 |
| BTR | DFW | 16.02 | 2233 |
| GSO | LGA | 15.99 | 1162 |
