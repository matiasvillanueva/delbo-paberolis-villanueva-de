# delbo-paberolis-villanueva-de

Pipeline Medallion de vuelos domésticos de EE.UU. en 2015, sobre Azure Databricks. Gold publica el modelo de datos para las preguntas de puntualidad y el dataset de entrenamiento. No entrena un modelo.

## Estructura

- `bronze/`, `silver/`, `gold/`: notebooks de Databricks. Cada uno tiene su transformación, con una celda de markdown que explica por qué antes del código.
- `commons/`: lo que usan más de un notebook. El nombre de las tablas y el overwrite (`tables`), el id de lote (`batch`), el log de ingesta de Bronze (`audit`), el GET con reintentos (`http`) y la fecha cruda del vuelo (`flights`), que clima y feriados tienen que armar igual.
- `gold/queries.sql`: las tres consultas de puntualidad, sobre la estrella.
- `tests/`: pruebas que corren en la máquina local, sin cluster. Importan las funciones puras de cada notebook.
- `layers/`: qué hace cada capa, dónde está el código y por qué se tomó cada decisión.
- `deliverables/`: informe, diccionario de Gold y las tres consultas con su resultado.
- `doc/assignment.pdf`: enunciado del trabajo.
- `scripts/connect.py`: prueba de conexión al SQL warehouse.

## Bronze

Los notebooks se ejecutan desde el Git folder del workspace, en este orden:

1. `bronze/ingest_flights`: carga los tres CSV del volume en `airlines`, `airports` y `flights`.
2. `bronze/ingest_weather`: pide a Open-Meteo el clima de los 50 orígenes con más vuelos y guarda el JSON entero. Silver publica una fila por hora de reloj.
3. `bronze/ingest_holidays`: pide a Nager.Date los feriados de Estados Unidos.

Los pasos 2 y 3 leen las tablas del paso 1 y no dependen entre sí. Cada corrida es un full load: reemplaza las tablas, así que re-ejecutar no duplica filas.

Parámetros (widgets), con su valor por defecto:

| Widget | Default | Notebooks |
|---|---|---|
| `catalog` | `delbo-paberolis-villanueva-de` | los tres |
| `batch_id` | vacío: usa el timestamp de la corrida | los tres |
| `volume_path` | `/Volumes/delbo-paberolis-villanueva-de/bronze/csv` | vuelos |
| `start_date`, `end_date` | `2015-01-01`, `2015-12-31` | clima y feriados |
| `top_n` | `50` | clima |

Cada carga queda en `bronze.ingestion_log`, y lo que no se pudo ingestar en `bronze.ingestion_rejects`.

## Silver y Gold

Después de Bronze, en este orden:

1. `silver/build_silver`
2. `gold/build_star` y `gold/build_training`, en cualquier orden. Los dos leen Silver.

Esos tres notebooks reciben el catálogo por el widget `catalog`. El default, y el valor del Job, es `delbo-paberolis-villanueva-de`. Reemplazan las tablas. Las decisiones están en `layers/silver.md` y `layers/gold.md`.

## Setup local

```bash
conda env create -f environment.yml
conda activate de
cp .env.example .env
```

Completá `DATABRICKS_TOKEN` en `.env` con un access token del workspace. El archivo `.env` no se commitea.

Si el entorno ya existe y cambian las dependencias:

```bash
conda env update -f environment.yml --prune
```

## Pruebas

```bash
conda activate de
pytest
```

## Probar la conexión

```bash
conda activate de
python scripts/connect.py
```

Imprime cuántas filas hay en las tablas Gold y cinco vuelos de la estrella. No escribe nada.
