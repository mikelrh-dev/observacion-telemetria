# Semana 3 — Capa Bronze: ingesta e implementación

Este documento reúne el material para rellenar el apartado 3 del ODT
(`3. Capa BRONZE`, apartados `3.1` a `3.7`). Toma como base el ODT actualizado el 11/12/2026 y lo
contrasta con los notebooks `00`, `01` y los cuatro `02`, el contrato de ingesta y el README.

Hay que distinguir tres cosas: las carpetas y permisos preparados por `00`, las tablas externas
registradas por `01` y los datos realmente ingeridos por cada `02`. Registrar una tabla Silver o
de cuarentena en Hive no significa que esa capa ya tenga datos cargados.

## Cambios a trasladar al ODT en los apartados anteriores al 3

El ODT de diciembre describía una arquitectura todavía pendiente de ejecutar. Al pasarlo al
documento, conviene corregir como mínimo lo siguiente:

| Apartado del ODT | Qué ha cambiado | Cómo reflejarlo |
|---|---|---|
| `2.1. Diagrama general de la arquitectura` | Dice que la ingesta y las transformaciones están pendientes. | Bronze ya tiene las cuatro fuentes ingeridas y comprobadas; Silver sigue pendiente de procesamiento y Gold/Airflow son fases futuras. |
| `2.2. Tecnologías utilizadas` | Falta Python como mecanismo concreto de la ingesta PostgreSQL. | Añadir el intérprete Python de Zeppelin para la API REST y la subida con `hdfs dfs -put`. Debe precisarse además si se mantiene YARN en el diagrama o se incluye en esta lista. |
| `2.3. Orígenes de datos` — PostgreSQL | Habla de guardar «como JSON» y deja la frecuencia sin concretar. | La extracción es batch desde Python: valida cada respuesta como lista de objetos y la guarda directamente como JSON Lines. En el entorno de Zeppelin probado se accedió mediante `http://127.0.0.1:3000`. La ejecución ha sido manual; no hay una frecuencia automática definida. |
| `2.3. Orígenes de datos` — CSV | Dice que se procesará «por lotes». | En la práctica se usa un `readStream` de ficheros: Spark vigila la carpeta HDFS y va incorporando los archivos completos que aparecen, en modo `append` y con checkpoint propio. |
| `2.3. Orígenes de datos` — JSON y Kafka | La idea JSON Lines es correcta, pero falta precisar el tratamiento. | CSV y JSON se leen como texto, línea por línea. De Kafka solo se conserva `value` como texto; no se guardan metadatos del mensaje. |
| `2.5. Arquitectura HDFS` | No aparecen los checkpoints y PostgreSQL queda como una sola carpeta. | Añadir `checkpoints/` para CSV, JSON y Kafka, y las cuatro subcarpetas PostgreSQL: `edificios`, `dispositivos`, `metricas` y `mediciones_historicas`. El `00` también concede a `zeppelin` recorrido y escritura solo en esas cuatro carpetas Bronze. |
| `2.6. Arquitectura Hive` | Registra 15 tablas: 4 Bronze, 7 Silver y 4 de cuarentena; Silver aparece como JSON Lines. | Ahora son 21 tablas externas: 7 Bronze, 7 Silver y 7 de cuarentena. PostgreSQL se separó por conjunto y las definiciones Silver registradas en `01` son Parquet. Esto es una definición; la carga Silver sigue pendiente. |

Los apartados `1.1` y `1.3` no necesitan cambios de fondo por esta semana: el problema y el reparto
por orígenes siguen siendo los definidos al principio.

## 3.1. Objetivos de la capa

La capa Bronze conserva los datos tal como llegan de cada origen, antes de validarlos o
transformarlos. Su finalidad es dejar una copia recuperable y consultable del dato bruto sobre la
que Silver pueda trabajar después sin depender de que la fuente siga disponible.

Por eso, en Bronze:

- se guarda un registro por línea de texto;
- no se parsean ni se normalizan JSON o CSV, salvo la conversión ya decidida de las respuestas
  PostgreSQL de array JSON a JSON Lines;
- no se renombran campos, no se filtran registros por reglas de negocio y no se deduplica;
- cada fuente —y, en PostgreSQL, cada conjunto— tiene su propia ruta y, cuando procede, su propia
  tabla Hive y checkpoint.

La ingesta es acumulativa: repetir una captura añade archivos nuevos. La deduplicación y la
normalización corresponden a Silver, no a esta capa.

## 3.2. Procesos de ingesta por cada origen de datos

Antes de ingerir hay que ejecutar `00-Crear_estructura_HDFS.zpln`, que crea las carpetas, y
`01-Crear_base_y_tablas_por_capa.zpln`, que registra las tablas externas. Después, cada notebook
`02` se ejecuta de forma independiente.

| Origen | Notebook | Mecanismo | Qué se conserva en Bronze |
|---|---|---|---|
| PostgreSQL API REST | `02_ingesta_bronze_postgresql.zpln` | Batch en Python 2.7 de Zeppelin. Consulta `/edificios`, `/dispositivos`, `/metricas` y `/mediciones`; valida que cada respuesta sea una lista de objetos y la escribe como JSON Lines. | Un archivo `.jsonl` por conjunto y ejecución, subido directamente con `hdfs dfs -put` a su carpeta PostgreSQL. `/mediciones` va a `mediciones_historicas`. |
| CSV | `02_ingesta_bronze_csv.zpln` | `readStream` en formato `text` sobre `/ethazi/fuentes/grupo3/csv`. | Cada línea física del CSV, incluida la cabecera, como una línea de texto en `bronze/csv`. |
| JSON | `02_ingesta_bronze_json.zpln` | `readStream` en formato `text` sobre `/ethazi/fuentes/grupo3/json`. | Cada objeto JSON Lines, sin parsear, en `bronze/json`. |
| Kafka | `02_ingesta_bronze_kafka.zpln` | `readStream` sobre el topic `ethazi_telemetria` de `hadoop-master1.tartangalh.eus:9092`. Convierte `value` de bytes a String. | Solo el JSON de `value`, un evento por línea, en `bronze/kafka`. No se guardan `key`, `headers`, `topic`, `partition` ni `offset`. |

PostgreSQL tuvo primero un flujo mixto Scala–Python–Scala: Python consultaba la API y dejaba los
archivos en una zona intermedia de HDFS, y Scala los copiaba a Bronze. Funcionaba, pero era más
largo. El bloqueo de la escritura directa era de permisos HDFS: el Python de Zeppelin se ejecuta
como `zeppelin`. Al ampliar el `00` con recorrido por las carpetas padre y escritura en las cuatro
carpetas PostgreSQL de Bronze, Python pudo cargar directamente. Se eligió ese flujo por ser más
corto y sencillo de seguir; no usa staging intermedio ni copia posterior.

El notebook CSV se renombró desde `CSV_Bronze_Silver.zpln` a
`02_ingesta_bronze_csv.zpln` para uniformar los cuatro `02`. El contenido revisado solo hace la
ingesta Bronze; el antiguo nombre podía dar a entender que también procesaba Silver.

## 3.3. Procesamiento batch y streaming

PostgreSQL es **batch** porque se descargan capturas completas de la API. Cada ejecución crea
archivos nuevos con nombre `conjunto-marca_temporal-aleatorio.jsonl`; al repetirse, añade otra
captura sin reemplazar ni deduplicar las anteriores. No tiene checkpoint de streaming.

CSV y JSON usan **streaming de ficheros**: Spark vigila la carpeta de entrada y procesa los
archivos que van apareciendo. Para que esto sea fiable, cada archivo debe publicarse completo, con
un nombre único y sin reescribirse una vez que es visible para el lector. CSV exige además una
línea física por registro; JSON exige JSON Lines, un objeto por línea. Si un JSON se escribiera
formateado en varias líneas, el lector de texto lo trataría como varios registros.

Kafka usa **streaming de mensajes**. Se configuró `startingOffsets = "earliest"` para el primer
arranque de una consulta nueva, de modo que pudiera empezar por los mensajes aún retenidos en el
topic. Si la consulta se reinicia con el mismo checkpoint, Spark continúa desde el progreso
guardado allí; no vuelve a `earliest`.

La norma vigente fija la misma salida para CSV, JSON y Kafka: una columna String `value`, escritura
directa `text` en modo `append`, destino Bronze propio y checkpoint propio. El lector cambia según
la fuente; la estructura de escritura, la comprobación de estado, la parada de la propia consulta y
la verificación Hive son comunes. Kafka es el modelo de esa forma.

## 3.4. Almacenamiento en HDFS

La raíz del proyecto es `/user/iabd-user7/observatorio-telemetria/`.

```text
observatorio-telemetria/
├── bronze/
│   ├── postgresql/{edificios,dispositivos,metricas,mediciones_historicas}/
│   ├── csv/
│   ├── json/
│   └── kafka/
├── silver/{edificios,dispositivos,metricas,mediciones_historicas,consumos_energia,incidencias,telemetria}/
├── quarantine/{postgresql/{edificios,dispositivos,metricas,mediciones_historicas},csv,json,kafka}/
├── checkpoints/{bronze_csv_consumos,bronze_json_incidencias,bronze_kafka_telemetria}/
├── gold/
└── hive/grupo3_observacion_telemetria.db/
```

En Bronze, Hive lee las líneas como `raw_record STRING` con formato `TEXTFILE`. La extensión del
archivo de salida no cambia el contenido: lo importante es que cada registro ocupe una línea. Los
checkpoints no contienen datos de Bronze; guardan el progreso de streaming. Spark crea en ellos su
estado interno (`commits`, `metadata`, `offsets` y `sources`) al arrancar la consulta con
`.start()`.

Esto último tuvo una consecuencia práctica al regenerar el proyecto. Al borrar y recrear HDFS y la
base Hive, el `00` volvió a preparar las carpetas padre, pero el directorio interno `sources` de
los checkpoints ya creados podía quedar con modo efectivo `750`: el grupo `iabd` podía leer y
recorrerlo, pero no escribir, y por tanto otro usuario no podía borrarlo al pasarlo a `.Trash`.
No es un defecto de los notebooks `02` ni forma parte de la ingesta normal. Quedó documentado en
el contrato como un parche puntual para regeneraciones: con las consultas paradas, el propietario
de cada `sources` aplica `770` solo a ese directorio antes de mover o borrar el árbol antiguo. No
se aplica recursivamente ni corrige una copia que ya esté en `.Trash`.

## 3.5. Tablas Hive

El notebook `01` registra 21 tablas externas en la base
`grupo3_observacion_telemetria`: siete Bronze, siete Silver y siete de cuarentena. Hive guarda el
esquema y la `LOCATION` de cada tabla; los archivos permanecen en HDFS aunque se elimine el
registro de la tabla.

Las siete tablas Bronze exponen únicamente `raw_record STRING` en `TEXTFILE`:

- `bronze_postgresql_edificios`, `bronze_postgresql_dispositivos`,
  `bronze_postgresql_metricas` y `bronze_postgresql_mediciones_historicas`;
- `bronze_csv`, `bronze_json` y `bronze_kafka`.

Separar PostgreSQL por conjunto sustituye el esquema inicial de una única
`bronze_postgresql`: cada conjunto tiene necesidades, volumen y procesamiento posterior distintos,
y las mediciones históricas quedarían mezcladas con los datos de referencia si compartieran tabla.

Las siete tablas Silver están definidas con columnas tipadas y `PARQUET`; las cuatro de eventos
llevan partición `dt` y las tres de referencia, no. Las siete de cuarentena también son Parquet y
comparten `raw_record`, `error_reason`, `source_path`, `quarantined_at` y partición `dt`. Cambiar
una definición a Parquet no convierte archivos que ya existieran en HDFS, y registrar estas tablas
no significa que Silver o cuarentena tengan ya datos.

## 3.6. Validaciones y evidencias de funcionamiento

La comprobación funcional se hizo ejecutando los notebooks en Zeppelin contra el clúster; no hay
una suite local de Spark en el repositorio. Para cada fuente se comprobó que los archivos llegaban
a HDFS y que Hive podía leerlos tras refrescar la tabla (`REFRESH TABLE`), inspeccionar
`raw_record` y contar filas.

Las evidencias guardadas en los `.zpln` corresponden a ejecuciones concretas:

- **PostgreSQL:** la ejecución guardada del notebook oficial obtuvo HTTP 200 en los cuatro
  endpoints y escribió las cuatro capturas. Tras el refresco, Hive devolvió los mismos recuentos
  de esa ejecución: 3 edificios, 5 dispositivos, 3 métricas y 13.457 mediciones. Al repetir la
  ingesta, los totales serán acumulativos.
- **CSV:** la celda guardada evidencia la consulta activa. La lectura de `bronze_csv` forma parte
  de la verificación común de Bronze mediante los archivos en HDFS y las consultas Hive de refresco,
  muestra y recuento.
- **JSON:** origen, Bronze en texto y tabla Hive coinciden en 965 líneas en la evidencia guardada.
- **Kafka:** la consulta aparece activa y las celdas `%spark.sql` muestran registros y un recuento
  de la tabla tras el refresco.

Estas pruebas demuestran que la lectura como texto funciona. No demuestran por sí solas que cada
JSON sea semánticamente válido ni que un CSV cumpla el esquema esperado; eso corresponde a las
validaciones de Silver. Los resultados guardados en un `.zpln` tampoco garantizan el estado actual
del clúster.

## 3.7. Decisiones técnicas y justificación

| Decisión | Alternativa descartada | Justificación |
|---|---|---|
| Bronze en texto, una línea por registro | Parsear o normalizar desde la ingesta | Se conserva el origen recuperable y se retrasa la interpretación a Silver. |
| PostgreSQL directo desde Python | Flujo mixto con staging HDFS y copia Scala posterior | Tras dar a `zeppelin` la ACL necesaria en el `00`, es más corto y mantiene un solo lenguaje para esa captura. |
| Cuatro carpetas y tablas PostgreSQL | Una única tabla `bronze_postgresql` | Separa referencias pequeñas de mediciones históricas y facilita su tratamiento posterior. |
| CSV/JSON leídos como `text` | Leerlos ya como CSV/JSON estructurado | Así Bronze conserva líneas físicas; en CSV, también la cabecera. |
| Kafka: solo `value` | Guardar también metadatos del mensaje | Decisión vigente: Bronze conserva el JSON del evento y no los metadatos del mensaje. |
| `append` sin deduplicar en Bronze | Sobrescribir o deduplicar al ingerir | Bronze es acumulativo y conserva capturas; repetir una ejecución puede duplicar el origen, y esa limpieza corresponde a capas posteriores. |
| Checkpoint propio por consulta | Compartir checkpoint o borrarlo para reiniciar | Cada checkpoint guarda offsets/progreso de su consulta. Borrarlo puede hacer que se reprocesen datos ya vistos. |
| Silver y cuarentena definidos en Parquet | Mantener la definición inicial JSON Lines de Silver | Es la decisión registrada en `01`. No convierte automáticamente datos ya escritos ni implica que Silver esté cargada. |
| Kafka como referencia de ciclo de vida | Depender de una función común entre notebooks | Cada `.zpln` se entiende por separado en Zeppelin. Cambia el lector; la salida, el estado, la parada y la verificación siguen la misma norma en los tres. |
| Parche `sources` solo para regenerar | Poner un `chmod` en la ingesta normal | El problema aparece al mover/borrar un árbol regenerado, no al ingerir. Por eso es una operación manual, acotada al `sources` de cada checkpoint y ejecutada por su propietario. |

Silver y cuarentena, Gold y Airflow corresponden a fases siguientes. El contrato vigente fija el
patrón común de ingesta; esta nota no modifica los notebooks de CSV/JSON.
