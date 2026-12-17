# Contrato de trabajo para las ingestas Bronze

Este documento define una estructura común para las ingestas Bronze independientes por origen.
El notebook `00-Crear_estructura_HDFS.zpln` prepara previamente en HDFS los directorios de Bronze
y sus checkpoints; los notebooks de ingesta se crean después usando esas rutas. La ingesta Kafka
ya cuenta con el notebook `02_ingesta_bronze_kafka.zpln`; los patrones de CSV y JSON descritos aquí
sirven de guía para sus respectivos notebooks, y la extracción PostgreSQL mantiene su proceso propio.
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

Por tanto, el código no será idéntico de principio a fin: cambia el lector y su configuración. Lo
que se puede compartir es la forma de salida y, si conviene, una función auxiliar común para
escribir la columna `value` como líneas de texto. En Zeppelin, esa función tendría que estar
disponible en cada notebook o importarse desde código compartido; no se debe asumir que una variable
definida en otro `.zpln` existe en esta sesión.

Las muestras de `docs/fuentes_ejemplo/` encajan con este enfoque: el CSV tiene cabecera y registros
en líneas físicas; las incidencias y el evento Kafka son objetos JSON compactos, uno por línea. La
muestra `API REST.txt` representa respuestas como diccionarios de Python, no como JSON literal; no
debe usarse como si fueran los bytes reales de la respuesta REST.

## Fragmento de referencia para CSV, JSON y Kafka

Este fragmento ilustra la salida común que pueden usar los notebooks `02_ingesta_bronze_*.zpln`.
Cada notebook trabaja con **su propio** DataFrame de streaming y sus rutas; no inicia las tres
consultas a la vez. El notebook Kafka ya implementa este patrón directamente, sin depender de una
función compartida entre notebooks.

```scala
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.streaming.StreamingQuery

val lakeRoot = "/user/iabd-user7/observatorio-telemetria"

def startBronzeTextQuery(
    queryName: String,
    source: DataFrame,
    outputPath: String,
    checkpointPath: String
): StreamingQuery = {
  source
    .select(col("value").cast("string").as("value"))
    .writeStream
    .queryName(queryName)
    .format("text")
    .outputMode("append")
    .option("path", outputPath)
    .option("checkpointLocation", checkpointPath)
    .start()
}
```

La función espera un DataFrame de streaming con una columna `value`. Cada notebook crea su lector y
llama a la función una sola vez. Los fragmentos siguientes son ejemplos separados; no se deben
pegar juntos en un mismo notebook de producción.

### Notebook CSV

```scala
val csvInputPath = "/ethazi/fuentes/grupo3/csv"

val csvLines = spark.readStream
  .format("text")
  .load(csvInputPath)

val bronzeCsvQuery = startBronzeTextQuery(
  "bronze_csv_consumos",
  csvLines,
  s"$lakeRoot/bronze/csv",
  s"$lakeRoot/checkpoints/bronze_csv_consumos"
)
```

### Notebook JSON

```scala
val jsonInputPath = "/ethazi/fuentes/grupo3/json"

val jsonLines = spark.readStream
  .format("text")
  .load(jsonInputPath)

val bronzeJsonQuery = startBronzeTextQuery(
  "bronze_json_incidencias",
  jsonLines,
  s"$lakeRoot/bronze/json",
  s"$lakeRoot/checkpoints/bronze_json_incidencias"
)
```

### Notebook Kafka

```scala
val kafkaLines = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "hadoop-master1.tartangalh.eus:9092")
  .option("subscribe", "ethazi_telemetria")
  .load()
  .selectExpr("CAST(value AS STRING) AS value")

val bronzeKafkaQuery = startBronzeTextQuery(
  "bronze_kafka_telemetria",
  kafkaLines,
  s"$lakeRoot/bronze/kafka",
  s"$lakeRoot/checkpoints/bronze_kafka_telemetria"
)
```

El notebook API REST de PostgreSQL no usa esta función salvo que su mecanismo concreto produzca un
DataFrame de streaming compatible. No se fuerza ese diseño: conserva su extracción propia y escribe
cada conjunto de datos como JSON Lines en su carpeta Bronze correspondiente:
`bronze/postgresql/edificios`, `bronze/postgresql/dispositivos`,
`bronze/postgresql/metricas` y `bronze/postgresql/mediciones_historicas`.

## Comprobar la lectura de Bronze desde Hive

Después de que la ingesta haya escrito datos, cada notebook puede comprobar con `%spark.sql` que
la tabla externa Hive correspondiente permite leerlos. Primero se refresca la tabla; después se
muestran algunos registros y se cuenta el total disponible. En el ejemplo Kafka:

```sql
%spark.sql
REFRESH TABLE grupo3_observacion_telemetria.bronze_kafka
```

```sql
%spark.sql
SELECT raw_record
FROM grupo3_observacion_telemetria.bronze_kafka
LIMIT 10
```

```sql
%spark.sql
SELECT COUNT(*)
FROM grupo3_observacion_telemetria.bronze_kafka
```

En cada notebook se sustituye `bronze_kafka` por la tabla de su origen: `bronze_csv` o
`bronze_json`. Para PostgreSQL se comprueba cada tabla por separado:
`bronze_postgresql_edificios`, `bronze_postgresql_dispositivos`,
`bronze_postgresql_metricas` y `bronze_postgresql_mediciones_historicas`. La consulta de muestra
permite inspeccionar el contenido y el recuento confirma cuántas filas puede leer Hive en ese momento.

## Contrato común propuesto

- **Independencia:** un notebook por fuente y responsable; cada notebook inicia y detiene solo su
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
  partition ni offset; el equipo debe decidir si requiere esa trazabilidad.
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
  
