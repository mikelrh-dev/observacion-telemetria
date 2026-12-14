# Semana 2 — Diseño de la arquitectura

Este documento reúne el trabajo de arquitectura de la Semana 2 a partir del apartado 2 del ODT y
de las notas de contexto y revisión. Refleja la versión del ODT actualizada el 11/12/2026; el estado
de ejecución que describe corresponde a esa fecha.

## 2.1. Diagrama general de la arquitectura

La solución se diseñó con un enfoque ELT para conservar los datos de origen antes de procesarlos.
Spark sobre YARN recogerá los datos de las cuatro fuentes y los guardará en Bronze. Después se
validarán y normalizarán en Silver, separando los registros rechazados en cuarentena. Gold se reserva
para futuras agregaciones e indicadores.

Hive Metastore registra las tablas externas y Spark SQL permite consultarlas. Airflow se prevé para
planificar y supervisar los procesos.

![Diagrama general de la arquitectura](../dig_general.png)

Al actualizarse el ODT, la estructura HDFS y el catálogo de tablas estaban preparados; la ingesta y
las transformaciones aún figuraban pendientes. Gold y Airflow se planteaban para más adelante.

## 2.2. Tecnologías utilizadas

| Tecnología | Función descrita en el ODT |
|---|---|
| HDFS | Almacenamiento distribuido disponible en el clúster para compartir y organizar los datos. |
| Spark y Spark SQL | Procesamiento distribuido y consulta o combinación de fuentes mediante SQL. |
| Hive | Catálogo compartido de tablas y sus ubicaciones en HDFS. |
| Apache Kafka | Entrada de eventos de telemetría en tiempo real. |
| PostgreSQL y API REST | Acceso a los datos de referencia y a las mediciones históricas. |
| Apache Zeppelin | Entorno para ejecutar Scala, Spark y SQL sobre el clúster. |
| Airflow | Herramienta prevista para automatizar las tareas y supervisar errores. |

El diagrama sitúa Spark sobre YARN, aunque YARN no aparece en esta lista de tecnologías.

## 2.3. Orígenes de datos

| Origen | Contenido y acceso descritos |
|---|---|
| PostgreSQL mediante API REST | Edificios, dispositivos, métricas y mediciones históricas. El ODT plantea extraerlos por lotes y guardarlos como JSON; frecuencia y estrategia de actualización se concretarían más adelante. |
| Kafka | Eventos JSON del topic `ethazi_telemetria`, en `hadoop-master1.tartangalh.eus:9092`. En Bronze se almacenará un objeto JSON completo por línea (JSON Lines). |
| CSV | Archivos publicados en HDFS cada cinco minutos durante el horario del reto. Contienen identificador de registro y edificio, fecha, consumo en kWh y coste en euros. Se conservará CSV en Bronze. |
| JSON | Archivos publicados en HDFS cada cinco minutos durante el horario del reto. Contienen identificador de incidencia y dispositivo, fecha, tipo y gravedad. Se conservará JSON Lines, un objeto por línea. |

## 2.4. Modelo de datos

El modelo lógico de Silver consta de siete entidades:

| Entidad | Origen | Campos del modelo lógico |
|---|---|---|
| `EDIFICIOS` | PostgreSQL | `id_edificio STRING` (PK), `nombre_edificio STRING`, `ubicacion STRING`. |
| `DISPOSITIVOS` | PostgreSQL | `id_dispositivo STRING` (PK), `id_edificio STRING` (FK), `tipo_dispositivo STRING`. |
| `METRICAS` | PostgreSQL | `id_metrica STRING` (PK), `nombre_metrica STRING`, `unidad_referencia STRING`. |
| `MEDICIONES_HISTORICAS` | PostgreSQL | `id_medicion INT` (PK), `id_dispositivo STRING`, `id_metrica STRING`, `fecha_hora TIMESTAMP`, `valor DOUBLE`, `unidad STRING`. |
| `CONSUMOS_ENERGIA` | CSV | `id_registro STRING` (PK), `id_edificio STRING`, `fecha_hora TIMESTAMP`, `consumo_kwh DOUBLE`, `coste_eur DOUBLE`. |
| `INCIDENCIAS` | JSON | `id_incidencia STRING` (PK), `id_dispositivo STRING`, `fecha_hora TIMESTAMP`, `tipo_incidencia STRING`, `gravedad STRING`. |
| `TELEMETRIA` | Kafka | `id_evento STRING` (PK), `id_dispositivo STRING`, `id_metrica STRING`, `fecha_hora TIMESTAMP`, `valor DOUBLE`, `unidad STRING`. |

Las relaciones son de uno a muchos: un edificio puede tener varios dispositivos y consumos; un
dispositivo puede generar varias mediciones, incidencias y observaciones de telemetría; una métrica
puede describir varias mediciones y eventos.

En Silver se unificarán nombres, tipos, identificadores y fechas. La conversión a UTC se concretará
cuando se confirme la zona horaria de origen. En la telemetría, `metric` contiene códigos como
`M02` y se normaliza a `id_metrica`. La imagen del modelo coincide con el diagrama del README y
muestra `id_medicion INT` e `id_metrica STRING`.

![Modelo lógico de Silver](../mvp-silver.jpeg)

## 2.5. Arquitectura HDFS

La raíz del proyecto es `/user/iabd-user7/observatorio-telemetria/`.

```text
/user/iabd-user7/observatorio-telemetria/
├── bronze/{postgresql,csv,json,kafka}/
├── silver/{edificios,dispositivos,metricas,mediciones_historicas,consumos_energia,incidencias,telemetria}/
├── quarantine/{postgresql,csv,json,kafka}/
├── gold/
└── hive/grupo3_observacion_telemetria.db/
```

La nota `00-Crear_estructura_HDFS.zpln` prepara el árbol y los permisos del grupo `iabd`. La nota
`01-Crear_base_y_tablas_por_capa.zpln` registra las ubicaciones de las tablas externas. Gold es un
directorio reservado; no representa una capa analítica ya diseñada.

## 2.6. Arquitectura Hive

La base de datos es `grupo3_observacion_telemetria`, registrada en el catálogo Hive compartido y
ubicada bajo `hive/grupo3_observacion_telemetria.db`. Las tablas son externas: Hive registra su
esquema y ubicación, mientras que los archivos permanecen en HDFS si se elimina la definición de la
tabla.

| Capa | Tablas | Esquema y almacenamiento registrado |
|---|---|---|
| Bronze (4) | `bronze_postgresql`, `bronze_csv`, `bronze_json`, `bronze_kafka` | `raw_record STRING`, `TEXTFILE`, con una ubicación HDFS por fuente. |
| Silver (7) | `silver_edificios`, `silver_dispositivos`, `silver_metricas`, `silver_mediciones_historicas`, `silver_consumos_energia`, `silver_incidencias`, `silver_telemetria` | Columnas tipadas según el modelo lógico; `JsonSerDe` de HCatalog y `TEXTFILE` para JSON Lines. `dt STRING` en las cuatro tablas de eventos; las tres tablas de referencia no están particionadas. |
| Cuarentena (4) | `quarantine_postgresql`, `quarantine_csv`, `quarantine_json`, `quarantine_kafka` | `raw_record`, `error_reason`, `source_path`, `quarantined_at`, partición `dt`; Parquet. |
| Gold | Sin tablas | Capa todavía sin diseño. |

El formato inicial previsto para Silver era JSON Lines; Parquet quedaba como alternativa que se
investigaría y probaría. Cuarentena quedó declarada en Parquet. El DDL de `01` registró cuatro
tablas Bronze, siete Silver y cuatro de cuarentena: 15 tablas externas en total. Ese registro no
significaba por sí solo que hubiera datos cargados.

## Acuerdos y precisiones de esta etapa

- Kafka se persistirá en Bronze como JSON Lines, un evento por línea.
- Silver comienza con JSON Lines; Parquet se evaluará como alternativa.
- Cuarentena utiliza Parquet según el DDL registrado.
- El identificador de métrica de Silver es `id_metrica`; `id_medicion` es entero.
- La conversión a UTC depende de confirmar la zona horaria de origen.
- Gold y Airflow son objetivos futuros en esta etapa.
- La ejecución del notebook `00` dejó preparada la estructura HDFS y los permisos del grupo
  `iabd`. La ejecución del notebook `01` registró las 15 tablas; en la fecha del ODT, la ingesta y
  las transformaciones todavía figuraban pendientes.

