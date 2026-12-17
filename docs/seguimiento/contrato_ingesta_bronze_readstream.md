# Contrato de trabajo para las ingestas Bronze

Este documento define una estructura común para las ingestas Bronze independientes por origen.
El notebook `00-Crear_estructura_HDFS.zpln` prepara previamente en HDFS los directorios de Bronze
y sus checkpoints. CSV, JSON y Kafka tienen un notebook Structured Streaming independiente que
sigue este contrato; PostgreSQL mantiene su proceso batch propio.
Los cuatro conjuntos de datos de la API —edificios, dispositivos, métricas y mediciones históricas—
se guardan por separado bajo `bronze/postgresql/` y tienen tablas Hive independientes.

## Ingesta PostgreSQL por API REST con Python

Durante el desarrollo se probó primero un flujo mixto: Scala comprobaba el acceso a Bronze, Python
consultaba la API y guardaba los JSON Lines en un staging de HDFS, y Scala los copiaba a sus carpetas
definitivas. Ese recorrido funcionó, pero requería dos lenguajes y un paso intermedio.

El bloqueo de la escritura directa desde Python no era la conexión a la API, sino los permisos HDFS:
el intérprete se ejecuta como `zeppelin` y no podía escribir en Bronze. El notebook
`00-Crear_estructura_HDFS.zpln` ya daba acceso al grupo `iabd`; se amplió para que el usuario
`zeppelin` pudiera atravesar las carpetas padre y escribir en las cuatro ubicaciones PostgreSQL de
Bronze. Con ese cambio, Python pudo subir los ficheros directamente.

La ingesta batch se realiza íntegramente en Python. En el entorno de Zeppelin probado, accede a
`http://127.0.0.1:3000` como `zeppelin`.

La ingesta consulta `/edificios`, `/dispositivos`, `/metricas` y `/mediciones`. Comprueba que cada
respuesta sea una lista de objetos JSON y la convierte a JSON Lines, un objeto por línea.
`/mediciones` se guarda en `bronze/postgresql/mediciones_historicas`. Los ficheros se crean
temporalmente en el disco local del intérprete Python, se suben directamente con `hdfs dfs -put`
y se elimina la copia local al terminar; no se usa un staging temporal de HDFS.

La ingesta se ejecutó correctamente para los cuatro conjuntos y las celdas de comprobación Hive
refrescaron las tablas y confirmaron la lectura de sus registros. Este flujo es más corto y sencillo
de seguir porque elimina el staging HDFS y la copia posterior.

Los recuentos son acumulados porque cada ejecución añade otra captura; no reemplaza ni deduplica
registros anteriores.

## Organización por origen

No se plantea que un único notebook lea todas las fuentes. Cada responsable mantiene un notebook
independiente para su origen:

| Responsable/origen | Notebook | Patrón |
|---|---|---|
| PostgreSQL mediante API REST | `02_ingesta_bronze_postgresql.zpln` | Ingesta batch en Python; escribe por separado edificios, dispositivos, métricas y mediciones históricas. |
| CSV en HDFS | `02_ingesta_bronze_csv.zpln` | `readStream` de ficheros. |
| JSON Lines en HDFS | `02_ingesta_bronze_json.zpln` | `readStream` de ficheros. |
| Kafka | `02_ingesta_bronze_kafka.zpln` | `readStream` del topic; notebook creado y ejecutado. |

Cada notebook se ejecuta y mantiene de forma independiente. PostgreSQL tendrá su propia
implementación de extracción, aunque deberá respetar las convenciones comunes de Bronze. El patrón
de Structured Streaming se aplica a CSV, JSON y Kafka.

## Qué aportan los tres notebooks de aprendizaje

Los tres ejemplos usan un socket como origen, no CSV, JSON de HDFS ni Kafka:

- `Spark_socket_2NB7T6GW2.zpln`: enseña `readStream`, `writeStream`, modos de salida y triggers,
  con salida de prueba por consola.
- `Spark_ventanas_watermark_2NBF8761H.zpln`: usa el mismo socket y añade ventanas, marcas de agua
  y agregaciones. Sirve para estudiar procesamiento con estado, pero no para copiar a Bronze, que
  debe conservar el dato crudo.
- `Spark_hive_2NBTTP3N3.zpln`: agrega palabras y escribe cada micro-lote en Hive con `foreachBatch`
  y `mode("overwrite")`. Es una demostración de integración con Hive; `overwrite` y la agregación
  no corresponden a una ingesta append-only de datos originales.

El patrón común para los tres notebooks Structured Streaming es:

1. Cada notebook configura **un solo origen** con `spark.readStream`.
2. El flujo conserva el registro original, sin agregaciones ni normalización en Bronze.
3. La escritura usa la misma convención: `writeStream`, `text`, modo `append`.
4. Cada consulta tiene nombre, destino Bronze y checkpoint propio.

Por tanto, el código no será idéntico de principio a fin: cambia el lector y su configuración. Para
que cada notebook se entienda por separado, este contrato recomienda repetir directamente el bloque
breve de escritura común, en lugar de depender de una función definida en otro `.zpln`.

Las muestras de `docs/fuentes_ejemplo/` encajan con este enfoque: el CSV tiene cabecera y registros
en líneas físicas; las incidencias y el evento Kafka son objetos JSON compactos, uno por línea. La
muestra `API REST.txt` representa respuestas como diccionarios de Python, no como JSON literal; no
debe usarse como si fueran los bytes reales de la respuesta REST.

## Patrón común para CSV, JSON y Kafka

Los tres notebooks deben ser fáciles de reconocer entre sí, pero no tienen que tener un lector
idéntico. La diferencia se limita al bloque de entrada: CSV y JSON vigilan carpetas HDFS; Kafka se
conecta a un broker y se suscribe a un topic. Después de crear el DataFrame de streaming, los tres
convierten su campo de registro a `String` y usan el mismo patrón directo de escritura. Cada notebook
contiene el bloque completo; no depende de una función o variable definida en otro `.zpln`.

### 1. Bloque de entrada: cambia según el origen

En cada notebook se configura **solo uno** de estos lectores.

**CSV en HDFS**

```scala
val lakeRoot = "/user/iabd-user7/observatorio-telemetria"
val csvInputPath = "/ethazi/fuentes/grupo3/csv"

val csvSource = spark.readStream
  .format("text")
  .load(csvInputPath)
```

El lector `text` entrega una fila por línea física del archivo en la columna `value`. Por eso la
cabecera CSV también entra como texto y se conserva en Bronze; su interpretación corresponde a una
capa posterior.

**JSON Lines en HDFS**

```scala
val lakeRoot = "/user/iabd-user7/observatorio-telemetria"
val jsonInputPath = "/ethazi/fuentes/grupo3/json"

val jsonSource = spark.readStream
  .format("text")
  .load(jsonInputPath)
```

Se lee como texto, no como JSON estructurado: cada objeto JSON Lines queda conservado como una línea
en `value`, sin parsear ni renombrar sus campos.

**Kafka**

```scala
val lakeRoot = "/user/iabd-user7/observatorio-telemetria"
val kafkaSource = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "hadoop-master1.tartangalh.eus:9092")
  .option("subscribe", "ethazi_telemetria")
  .option("startingOffsets", "earliest")
  .load()
```

Kafka no lee ficheros: recibe columnas de mensaje, entre ellas `value` como bytes. El bloque común
de preservación que aparece a continuación convierte solo ese campo a texto. No conserva los
metadatos Kafka (`key`, `headers`, `topic`, `partition` ni `offset`).

### 2. Bloque común: conservar el registro y escribir en Bronze

Después del lector, cada notebook prepara la columna `value` como texto. Para Kafka el `cast` pasa
bytes a String; para los lectores `text` de CSV/JSON la columna ya es String, y el mismo bloque deja
explícita la forma común de salida:

```scala
import org.apache.spark.sql.functions.col

val recordsAsText = source
  .select(col("value").cast("string").as("value"))
```

En el notebook concreto, se sustituye `source` por `csvSource`, `jsonSource` o `kafkaSource`. A
continuación, se escribe ese DataFrame en el destino y checkpoint propios. Este bloque se copia en
cada notebook cambiando únicamente el nombre de consulta y las dos rutas:

```scala
val bronzeQuery = recordsAsText
  .writeStream
  .queryName("nombre_unico_de_consulta")
  .format("text")
  .outputMode("append")
  .option("path", "ruta_hdfs_bronze")
  .option("checkpointLocation", "ruta_hdfs_checkpoint")
  .start()
```

Por ejemplo, CSV usaría `bronze_csv_consumos`, `"$lakeRoot/bronze/csv"` y
`"$lakeRoot/checkpoints/bronze_csv_consumos"`; JSON y Kafka sustituyen esos valores por los nombres
y rutas de su tabla. Se prefiere este bloque directo a una función auxiliar: aunque repite unas
líneas, cada notebook se puede leer y ejecutar por separado en Zeppelin, siguiendo el modelo del
notebook Kafka.

### 3. Estado y parada controlada

Cada notebook conserva el handle que devuelve `.start()` y comprueba su propia consulta:

```scala
println(s"Consulta: ${bronzeQuery.name}")
println(s"Activa: ${bronzeQuery.isActive}")
```

Para detenerla, se ejecuta una celda explícita en ese mismo notebook:

```scala
bronzeQuery.stop()
```

No se deben detener indiscriminadamente todas las consultas activas de la sesión Spark. Cada notebook
inicia y detiene solo la suya. `processAllAvailable()` no sustituye a `stop()`: espera a que se
procese lo disponible, pero no finaliza por sí mismo la consulta; si siguen llegando datos, puede
seguir esperando.

### 4. Comprobación de lectura en Hive

Una vez escritos los datos, cada notebook refresca su tabla y comprueba algunas filas y el recuento.
Por ejemplo, en el notebook CSV se ejecutan estos párrafos por separado:

```sql
%spark.sql
REFRESH TABLE grupo3_observacion_telemetria.bronze_csv
```

```sql
%spark.sql
SELECT raw_record
FROM grupo3_observacion_telemetria.bronze_csv
LIMIT 10
```

```sql
%spark.sql
SELECT COUNT(*)
FROM grupo3_observacion_telemetria.bronze_csv
```

Para JSON se usa `bronze_json` y para Kafka, `bronze_kafka`. Estas consultas comprueban que Hive
puede leer el destino como `raw_record STRING`; no transforman el contenido ni son parte del flujo
de escritura.

El notebook API REST de PostgreSQL no sigue este patrón porque su mecanismo no produce un DataFrame
de streaming. No se fuerza ese diseño: conserva su extracción propia y escribe
cada conjunto de datos como JSON Lines en su carpeta Bronze correspondiente:
`bronze/postgresql/edificios`, `bronze/postgresql/dispositivos`,
`bronze/postgresql/metricas` y `bronze/postgresql/mediciones_historicas`.

Para PostgreSQL se comprueba cada tabla por separado:
`bronze_postgresql_edificios`, `bronze_postgresql_dispositivos`,
`bronze_postgresql_metricas` y `bronze_postgresql_mediciones_historicas`. La consulta de muestra
permite inspeccionar el contenido y el recuento confirma cuántas filas puede leer Hive en ese momento.

## Reglas del contrato común

- **Independencia:** un notebook por fuente; cada notebook inicia, comprueba y detiene solo su
  consulta. No hay un notebook que arranque los tres `readStream`.
- **Misma salida para CSV/JSON/Kafka:** una columna String `value`, un registro/línea por evento,
  formato de salida `text` y modo `append`.
- **Bronze sin transformación:** no agregar, renombrar campos, filtrar por reglas de negocio ni
  convertir unidades en esta capa.
- **Rutas separadas:** destinos `bronze/csv`, `bronze/json` y `bronze/kafka`; PostgreSQL usa una
  subcarpeta por conjunto bajo `bronze/postgresql/`. No leer desde una ruta Bronze como entrada de
  la propia consulta.
- **Checkpoint independiente:** una ruta HDFS estable por consulta, bajo `checkpoints/`. No compartir
  rutas entre consultas ni borrarlas para reiniciar una consulta normal. Si un origen se divide en
  varias consultas, cada consulta tendrá su checkpoint.
- **Ficheros de entrada:** JSON se asume JSON Lines y cada registro CSV debe ocupar una línea física.
  Los ficheros se deben publicar completos, con nombres únicos, y no reescribir una vez visibles
  para el lector. La cabecera CSV también se conservará como línea para interpretarla después.
- **Kafka:** el ejemplo conserva el `value` JSON del mensaje. No conserva key, headers, topic,
  partition ni offset; el alcance actual prioriza conservar el JSON del evento.
- **Kafka — offsets:** `startingOffsets = "earliest"` define el punto inicial al crear una consulta
  nueva y solo alcanza los mensajes que Kafka todavía conserva. Al reiniciar con el mismo checkpoint,
  Spark continúa desde el progreso guardado allí; no vuelve a `earliest`. No borrar el checkpoint
  para un reinicio normal.
- **PostgreSQL REST:** extrae por separado edificios, dispositivos, métricas y mediciones históricas.
  Su proceso y frecuencia se definen en su notebook; no se debe etiquetar automáticamente como streaming.

La meta aquí es conservar el **contenido de los registros**, no mantener los mismos objetos de
archivo ni copiarlos byte a byte. Spark escribirá nuevos archivos de salida (normalmente ficheros
`part-*`; el sufijo puede depender del writer/versión), pero el texto de cada registro seguirá siendo
CSV o JSON y la fuente no se borra. La extensión del archivo de salida no convierte el contenido:
`TEXTFILE` y la columna `raw_record STRING` del DDL Bronze están pensados para leer cada línea como
texto. En Kafka se conserva el JSON de `value`, no los metadatos del mensaje.

## Estructura de checkpoints preparada en HDFS

El notebook `00-Crear_estructura_HDFS.zpln` prepara `checkpoints/` junto a `bronze/`, `silver/`,
`gold/`, `quarantine/` y `hive/`, con una ruta independiente para cada consulta de CSV, JSON y
Kafka:

```text
observatorio-telemetria/
├── bronze/
├── silver/
├── gold/
├── quarantine/
├── checkpoints/
│   ├── bronze_csv_consumos/
│   ├── bronze_json_incidencias/
│   └── bronze_kafka_telemetria/
└── hive/
```

Los checkpoints guardan el progreso y el estado de las consultas, no los datos de Bronze. Las
rutas ya están creadas por el notebook `00`; esto prepara directorios y permisos, pero no inicia
consultas ni crea el estado interno de los checkpoints. PostgreSQL no tiene ruta de checkpoint
porque su extracción no se ha definido como streaming.
  
