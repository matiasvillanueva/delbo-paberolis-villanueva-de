# Pruebas

El enunciado pide pruebas automatizadas de la lógica de transformación, ejecutables sin correr el pipeline completo. El alcance lo define el grupo. Estas corren en la máquina local, con `pytest`, sin cluster y sin las tablas de Databricks.

Cada notebook es un módulo Python. Al importarlo ejecuta `import pyspark`, que en el workspace está instalado y en la máquina no. `tests/conftest.py` registra un módulo vacío si `pyspark` no está, para que pytest cargue las funciones puras y no intente abrir una sesión de Spark. Las funciones que arman dataframes no se prueban acá: necesitan el cluster.

## Qué se prueba

`tests/test_airports.py` cubre la elección de a quién se le pide clima y el techo de la cuota.

El ranking tiene que ignorar a quien no se puede consultar. El test arma seis orígenes. `10397` es un id de octubre y tiene 900 vuelos, más que nadie. `ECP` tiene 500 y coordenada vacía. Con `top_n` 3 el resultado es `ATL`, `DFW`, `ORD`. Los dos primeros no ocupan lugar. `ORD` y `DFW` empatan en 200 vuelos y el desempate es el código, así que `DFW` queda antes. Si el orden fuera solo por cantidad, dos corridas podrían elegir aeropuertos distintos.

La cuota se mide antes de llamar. `require_daily_budget(1000)` pasa con un límite de 10.000. `10001` lanza `RuntimeError` y no hay request. `seconds_until_hour_allows` espera a que salga de la ventana la llamada más vieja: con 4.990 de peso ya gastado, una llamada de 20 tiene que esperar 3.590 segundos. Una llamada de 6.000 contra un límite de 5.000 no se puede acomodar esperando y lanza `ValueError`.

`tests/test_gold_rules.py` cubre las reglas que cambian un valor de borde.

`scheduled_hour("2400")` y `scheduled_minute("2400")` devuelven 0. `600` es la hora 6 y el minuto 0. `2359` sigue siendo las 23. Sin esto, una salida `2400` buscaría el clima a las 24 y no encontraría fila.

Las bandas de clima se prueban en el corte, no en el medio del rango. Precipitación `0` es sin precipitación, `2.49` es leve y `2.5` ya es moderada. `7.6` es intensa. Un nulo sigue nulo. Viento `11.9` es calmo, `12` es brisa y `29` es fuerte. El mismo corte lo usa la dimensión y el hecho. Si el test y Spark discreparan en 2,5 mm, la pregunta 2 agruparía distinto que la prueba.

`dataset_split` corta por fecha. El 31 de agosto de 2015 es entrenamiento, el 1 de septiembre es validación y el 1 de noviembre es prueba. Un corte aleatorio metería diciembre en el entrenamiento.

`prior_delay_rates([(10, 4), (10, 1)])` devuelve `[None, 0.4]`. El primer día no tiene pasado. El segundo solo ve los 4 demorados de 10 del día anterior, no el suyo. Si la tasa del día incluyera los vuelos de ese día, la etiqueta ayudaría a predecir la etiqueta.

## Qué no entra

No se prueba el join de octubre, la conversión a hora de reloj, el armado de la estrella ni el filtro de la tabla de entrenamiento. Esas funciones arman dataframes de Spark. Correrlas es correr una parte del pipeline, y el enunciado pide que las pruebas se ejecuten sin eso. La regla peligrosa de cada una está sacada a una función pura y es la que pytest cubre: quién entra a los 50, la cuota, las 24:00, el borde de la banda, el corte de fechas y la tasa que no mira el futuro.
