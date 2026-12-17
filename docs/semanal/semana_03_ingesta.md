# Semana 3 — Ingesta e implementación

## Estructura de Bronze, Silver y Cuarentena

- Los cuatro conjuntos de PostgreSQL —edificios, dispositivos, métricas y mediciones históricas—
  se organizan por separado en HDFS y tienen tablas externas Hive independientes.
- Los notebooks `00-Crear_estructura_HDFS.zpln` y `01-Crear_base_y_tablas_por_capa.zpln` preparan
  las ubicaciones y registran 21 tablas externas: siete en Bronze, siete en Silver y siete en
  Cuarentena.
- Las siete tablas Silver se definieron en Parquet. Cuarentena también usa Parquet. Cambiar la
  definición de una tabla Hive no convierte automáticamente los archivos que ya hubiera en HDFS.

## Ingesta PostgreSQL por API REST

Se validó la ingesta batch de PostgreSQL íntegramente en Python desde Zeppelin, consultando
`/edificios`, `/dispositivos`, `/metricas` y `/mediciones` en `http://127.0.0.1:3000`. En el
entorno probado, el intérprete Python 2.7 se ejecuta como `zeppelin`.

Al principio se probó un flujo mixto: Scala comprobaba y copiaba los archivos en HDFS, mientras
Python consultaba la API y guardaba JSON Lines en una zona intermedia. Funcionó, pero era más largo
y requería dos lenguajes. Python no podía escribir directamente en Bronze por permisos HDFS, no por
un problema de conexión con la API. Se amplió `00-Crear_estructura_HDFS.zpln` con permisos de
recorrido y escritura para `zeppelin` en las cuatro carpetas PostgreSQL de Bronze. Con ese ajuste,
la carga directa desde Python quedó validada y se eligió por ser más sencilla de seguir.

La API devuelve un array JSON. Python valida que sea una lista de objetos y la convierte a JSON
Lines —un objeto por línea—, conservando los campos y valores. Los archivos se crean en un
directorio temporal local del intérprete, se suben directamente a sus ubicaciones Bronze con
`hdfs dfs -put` y se elimina la copia local. `/mediciones` se guarda en
`bronze/postgresql/mediciones_historicas` y en la tabla `bronze_postgresql_mediciones_historicas`.
No se usa staging intermedio en HDFS ni una copia posterior con Scala.

La ejecución de prueba completó la subida de los cuatro conjuntos y las consultas posteriores
refrescaron Hive y confirmaron que las tablas pueden leerlos. Los recuentos observados fueron
15 edificios, 25 dispositivos, 15 métricas y 64.885 mediciones. Son totales acumulados de varias
ejecuciones: cada ejecución añade otra captura y no reemplaza ni deduplica las anteriores. El
objetivo de esta prueba fue validar la carga directa y la lectura de los datos en Hive.

## Formato Bronze

Bronze conserva cada registro como texto, una línea por registro. JSON Lines sigue siendo texto y la
extensión del archivo (`.jsonl` o `.txt`) no cambia el contenido ni el formato `TEXTFILE` que Hive
lee en `raw_record STRING`. La conversión de las respuestas PostgreSQL (array JSON) a JSON Lines
cambia la presentación del JSON, no los campos ni sus valores.
