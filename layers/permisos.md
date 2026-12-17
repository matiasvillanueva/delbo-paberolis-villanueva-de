# Quién puede abrir el catálogo

Un grupo de recursos de Azure es la carpeta que junta lo de un trabajo. El de este pipeline es `rg-datos-curso`, en Brazil South. Adentro están el workspace de Databricks `matias-villanueva`, donde corren los notebooks y el job, y la cuenta de almacenamiento `adlsmatiasvillanueva`.

Esa cuenta es un data lake: guarda archivos en carpetas, no una base de tablas. El contenedor `delbo-paberolis-villanueva-de` es el cajón de esta entrega dentro de esa cuenta. La dirección que usa Databricks es `abfss://delbo-paberolis-villanueva-de@adlsmatiasvillanueva.dfs.core.windows.net/`.

Databricks no entra al data lake con el usuario que hace clic. Entra con un conector de acceso, `delbo-paberolis-villanueva-de`: una identidad de Azure creada para este trabajo. Los roles de esa identidad, sobre la cuenta de almacenamiento, dicen qué puede hacer:

- **Storage Blob Data Contributor** lee y escribe los archivos.
- **Storage Blob Delegator** le permite a Databricks pedir la clave con la que abre esos archivos.
- **Storage Account Contributor** administra la cuenta, por ejemplo crear la cola del aviso.
- **Storage Queue Data Contributor** lee esa cola.
- **EventGrid EventSubscription Contributor** deja suscribirse a Event Grid.

Event Grid es el servicio de Azure que avisa cuando aparece un archivo nuevo. El trigger del job escucha ese aviso para correr al llegar un CSV. Para usarlo, la suscripción `Azure for Students` tiene registrado el proveedor `Microsoft.EventGrid`.

En el workspace, la credencial de almacenamiento apunta a ese conector. La external location junta la credencial con la dirección del contenedor: es el permiso de Unity Catalog para usar ese camino. El catálogo `delbo-paberolis-villanueva-de` guarda ahí sus tablas. Unity Catalog es el catálogo de Databricks: nombres de tablas, quién puede verlas y en qué carpeta del data lake están. `bronze`, `silver` y `gold` son los esquemas, uno por capa. El volume `bronze.csv` es la carpeta de los tres CSV, vista desde Databricks como `/Volumes/delbo-paberolis-villanueva-de/bronze/csv`.

El permiso de los integrantes se dio una sola vez, sobre el catálogo. Unity Catalog lo hereda a los esquemas, a las tablas nuevas y al volume, así que el volume no lleva un grant aparte. `jtdelbo@mail.austral.edu.ar` y `jpaberolis@mail.austral.edu.ar` tienen `USE CATALOG` y `USE SCHEMA` para abrirlo, `BROWSE` y `READ METADATA` para ver nombres y comentarios, `SELECT` para leer las tablas y `READ VOLUME` para ver los CSV. No tienen rol en Azure: el data lake lo abre el conector. La cuenta dueña es la que corre los notebooks, reemplaza las tablas y sube los archivos.
