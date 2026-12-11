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
