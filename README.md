# Observación de telemetría

Reto colaborativo de Big Data para integrar datos energéticos y de telemetría de edificios,
procesarlos en un Data Lake y facilitar su consulta y análisis.

## Fuentes

| Origen | Ubicación o acceso | Contenido |
| --- | --- | --- |
| PostgreSQL mediante API REST | `hadoop-master1.tartangalh.eus:3000` | Edificios, dispositivos, métricas y mediciones históricas |
| Apache Kafka | `hadoop-master1.tartangalh.eus:9092`, topic `ethazi_telemetria` | Eventos JSON de telemetría de dispositivos |
| CSV en HDFS | `/ethazi/fuentes/grupo3/csv` | Consumos energéticos por edificio: fecha, kWh y coste |
| JSON en HDFS | `/ethazi/fuentes/grupo3/json` | Incidencias de dispositivos: fecha, tipo y gravedad; según el reto, cada archivo usa JSON Lines (un objeto por línea) |

## Convenciones

Como equipo, usamos estas convenciones para que las distintas fuentes y capas del Data Lake
puedan procesarse y consultarse de forma coherente. Las aplicamos en las transformaciones y
documentamos cualquier excepción que requiera una fuente concreta.

- **Fechas en UTC:** normalizamos a UTC las marcas temporales que procesamos en Silver. En
  Bronze conservamos el valor recibido de la fuente.
- **IDs canónicos:** en Silver usamos nombres y tipos comunes para los identificadores, de modo
  que podamos relacionar registros de distintas fuentes. En Bronze mantenemos los campos
  originales. En telemetría, `event_id` pasa a `id_evento`, `device_id` a `id_dispositivo` y
  `metric` a `id_metrica`, conservando los códigos como `M02` para relacionarlos con `metricas`.
- **Bronze conserva el origen:** guardamos los registros tal como se reciben, sin normalizarlos
  ni corregirlos en esta capa. Las transformaciones se hacen en capas posteriores.
- **Formato de las capas procesadas:** Silver se almacenará inicialmente como JSON Lines (un objeto
  por línea); se investigará y probará Parquet como alternativa, por lo que la decisión podría
  cambiar. El DDL (lenguaje de definición de datos: sentencias SQL que declaran bases, tablas y
  columnas) del notebook configura un lector JSON línea a línea para Silver y mantiene Parquet
  para Quarantine.
  Bronze conservará los datos sin normalizarlos: los consumos mantienen el formato CSV, las
  incidencias y las respuestas de la API REST se serializan como JSON. Los mensajes Kafka se
  persistirán como JSON Lines: un evento JSON por línea.
- **Partición `dt`:** particionamos por la fecha del evento, calculada en UTC, las tablas de
  eventos que lo requieran. No aplicamos esta partición automáticamente a las tablas de
  referencia.
- **Conservación de originales:** mantenemos en HDFS los datos de origen sin sobrescribirlos
  durante el procesamiento.

## Estructura

- notebooks/zeppelin/ = notas exportadas de Zeppelin, ejecutadas en el clúster Hadoop.
  Importar los archivos `.zpln` en Zeppelin; revisar y limpiar resultados antes de volver a exportar.
- src/ = lógica reutilizable si se extrae de los notebooks; Spark no se ejecuta localmente.
- dags/ = Airflow; sql/ = DDL/HQL de Hive; configs/ = umbrales y tablas de equivalencias de métricas.
- docs/ = memoria acumulativa, arquitectura y evidencias de cada hito.

### Crear la estructura del proyecto en HDFS

Importar `notebooks/zeppelin/00-Crear_estructura_HDFS.zpln` en Zeppelin y ejecutar sus párrafos
en orden con el intérprete Spark/Scala y la configuración Hadoop del clúster. La nota crea las
carpetas bajo `/user/iabd-user7/observatorio-telemetria`. Asigna acceso `rwx` al grupo HDFS
`iabd` y ACL predeterminadas para heredar permisos; en `/user/iabd-user7` solo concede recorrido,
no listado.

### Crear la base Hive y registrar las tablas por capa

Importar `notebooks/zeppelin/01-Crear_base_y_tablas_por_capa.zpln` en Zeppelin y ejecutar sus párrafos
en orden. Usa `%spark.sql` (no requiere el intérprete `%hive`) y comprueba que Spark esté
conectado al Hive Metastore compartido. Crea una base común con tablas externas (Hive registra su
esquema y ubicación HDFS; los archivos se almacenan aparte) prefijadas
`bronze_`, `silver_` y `quarantine_`, cada una con `LOCATION` en su carpeta HDFS. No crea
tablas Gold todavía. El DDL registra cuatro tablas externas Bronze, siete Silver y cuatro de
cuarentena. En Bronze, las tablas exponen el contenido como `raw_record`; las fuentes CSV y JSON
mantienen sus formatos, y la respuesta de la API se serializará como JSON. La forma de persistir
los mensajes Kafka será JSON Lines, un evento por línea. Silver también se almacenará inicialmente
como JSON Lines; se investigará Parquet como alternativa. El DDL actual refleja esa elección para
Silver y mantiene Parquet para Quarantine. Al
eliminar el registro externo en Hive, los archivos permanecen en HDFS.

## Diseño del Data Lake

El diseño separa la conservación de los datos recibidos, su validación y normalización, y su
explotación analítica. **El registro de tablas y la creación de directorios están implementados;
el diseño de transformaciones Silver está planteado, pero su ingesta y ejecución están pendientes.**
Gold es una fase futura que todavía no se ha diseñado.

| Capa | Propósito y tratamiento | Formato y ubicación prevista | Estado |
| --- | --- | --- | --- |
| **Bronze** | Conservar el contenido de cada origen sin normalizarlo, para poder recuperar el dato recibido. | Ubicaciones previstas: `bronze/postgresql`, `bronze/csv`, `bronze/json` y `bronze/kafka`, bajo `/user/iabd-user7/observatorio-telemetria/`. CSV conserva CSV; incidencias, API REST y Kafka se almacenan como JSON, con Kafka en JSON Lines (un evento por línea). | Hay cuatro tablas externas registradas; aún no se ha implementado la carga. |
| **Silver** | Validar calidad e integridad, normalizar nombres, tipos y fechas, y relacionar las fuentes mediante identificadores comunes. Los registros no válidos se separan en cuarentena. | El diseño contempla las siete entidades del modelo lógico. El formato inicial es JSON Lines, con `dt` como partición de las tablas de eventos. Se investigará y probará Parquet como alternativa. | Hay siete tablas externas registradas y cuatro tablas de cuarentena; el diseño de transformación está planteado, pero faltan ingesta y ejecución. |
| **Gold** | Fase futura de explotación analítica; su contenido se definirá más adelante. | Aún no se ha diseñado. | No hay tablas ni procesos Gold. |

La ingesta prevista distingue la naturaleza de las fuentes: PostgreSQL mediante API REST se extraerá
por lotes; los archivos CSV y JSON se procesarán conforme aparezcan en HDFS; Kafka se consumirá
como flujo de mensajes. En Bronze, Kafka se persistirá como JSON Lines: cada mensaje JSON completo
se escribirá como una línea, sin envolver los eventos en un array. La estrategia concreta de
extracción histórica e incremental, las frecuencias y la orquestación quedan pendientes de decisión
e implementación.
Airflow deberá automatizar y supervisar los procesos cuando se integre en la solución.

## Modelo de datos

### Bronze: datos de origen

Bronze conserva los registros originales sin aplicar transformaciones que impidan recuperar su
contenido. Estos ejemplos muestran los campos y valores observados en los ficheros de `docs/`;
no representan una conversión al esquema Silver.

#### Ejemplos de datos de origen

Los ejemplos muestran los campos y valores observados en cada fuente.

**PostgreSQL REST — edificios**

```json
{
  "id_edificio": "E001",
  "nombre": "Edificio Norte",
  "ubicacion": "Bilbao"
}
```

**PostgreSQL REST — dispositivos**

```json
{
  "id_dispositivo": "S001",
  "id_edificio": "E001",
  "tipo": "Temperatura"
}
```

**PostgreSQL REST — métricas**

```json
{
  "id_metrica": "M01",
  "nombre": "Temperatura",
  "unidad_referencia": "°C"
}
```

**PostgreSQL REST — mediciones**

```json
{
  "id_medicion": 1,
  "id_dispositivo": "S001",
  "id_metrica": "M01",
  "fecha": "2026-11-18T10:00:00",
  "valor": 21.5,
  "unidad": "°C"
}
```

**CSV — consumos**

| `id_registro` | `id_edificio` | `fecha` | `consumo_kwh` | `coste_eur` |
|---|---|---|---:|---:|
| `4b0a7a75-954a-4ca9-9b38-7de5aff63647` | `E002` | `2026-11-19T19:22:30.825441` | 21.14 | 3.81 |

**JSON — incidencias** (el archivo de ejemplo usa JSON Lines: un objeto por línea)

```json
{
  "id_incidencia": "4423fb81-2431-4635-a1dc-f55cacdf6e42",
  "id_dispositivo": "S003",
  "fecha": "2026-11-19T19:22:34.513806",
  "tipo": "fallo_sensor",
  "gravedad": "baja"
}
```

**Kafka — telemetría**

```json
{
  "event_id": "73a42728-1f1c-44dd-9b54-a2c25e508f65",
  "device_id": "S002",
  "metric": "M02",
  "value": 7.73,
  "unit": "kWh",
  "timestamp": "2026-11-19T16:05:43.120510"
}
```

Las muestras corresponden a [`API REST.txt`](docs/fuentes_ejemplo/API%20REST.txt),
[`consumos_20261119_192230.csv`](docs/fuentes_ejemplo/consumos_20261119_192230.csv),
[`incidencias_20261119_192230.json`](docs/fuentes_ejemplo/incidencias_20261119_192230.json) y
[`kafka_telemetria_ejemplo.json`](docs/fuentes_ejemplo/kafka_telemetria_ejemplo.json).

### Silver: modelo lógico

El modelo lógico de Silver se representa siguiendo el diagrama entidad-relación de referencia.
Los identificadores y las relaciones se muestran como parte del modelo conceptual; los datos
originales se conservan en Bronze.

```mermaid
erDiagram
    accTitle: Modelo entidad-relacion de las siete entidades
    accDescr: Las siete entidades del datalake y sus relaciones. Los identificadores respetan los tipos del modelo: id_medicion es entero y los demás identificadores son cadenas.

    EDIFICIOS ||--o{ DISPOSITIVOS : contiene
    EDIFICIOS ||--o{ CONSUMOS_ENERGIA : registra
    DISPOSITIVOS ||--o{ INCIDENCIAS : presenta
    DISPOSITIVOS ||--o{ MEDICIONES_HISTORICAS : genera
    DISPOSITIVOS ||--o{ TELEMETRIA : genera
    METRICAS ||--o{ MEDICIONES_HISTORICAS : describe
    METRICAS ||--o{ TELEMETRIA : describe

    EDIFICIOS {
        string id_edificio PK
        string nombre_edificio
        string ubicacion
    }
    DISPOSITIVOS {
        string id_dispositivo PK
        string id_edificio FK
        string tipo_dispositivo
    }
    METRICAS {
        string id_metrica PK
        string nombre_metrica
        string unidad_referencia
    }
    MEDICIONES_HISTORICAS {
        int id_medicion PK
        string id_dispositivo FK
        string id_metrica FK
        timestamp fecha_hora
        double valor
        string unidad
    }
    CONSUMOS_ENERGIA {
        string id_registro PK
        string id_edificio FK
        timestamp fecha_hora
        double consumo_kwh
        double coste_eur
    }
    INCIDENCIAS {
        string id_incidencia PK
        string id_dispositivo FK
        timestamp fecha_hora
        string tipo_incidencia
        string gravedad
    }
    TELEMETRIA {
        string id_evento PK
        string id_dispositivo FK
        string id_metrica FK
        timestamp fecha_hora
        double valor
        string unidad
    }
```

![Diagrama entidad-relación del modelo Silver](docs/mvp-silver.jpeg)

> `dt` no se muestra en este modelo lógico porque es una columna de partición física de Hive.
> La imagen representa el modelo lógico; las particiones físicas se documentan en el DDL de Hive.

## Enlaces del proyecto

- Repo GitHub: https://github.com/mikelrh-dev/observacion-telemetria
- Project Kanban: https://github.com/users/mikelrh-dev/projects/4

## Estado del reto

### Planificación
- [x] **Semana 1 (4 h) — Planificación y diseño:** definir el reto, repartir responsabilidades
  y fuentes, y entregar el contrato de equipo.
- [x] **Semana 2 (7 h) — Diseño detallado:** acordar la arquitectura, el Data Lake y el modelo lógico.

### Construcción y pruebas
- [ ] **Semanas 3–10:** implementar y probar progresivamente las evidencias del reto.
  - **Horas previstas:** S3: 4 h · S4: 7 h · S5: 2 h · S6: 2 h · S7–S10: 7 h por semana.
  - [ ] Documentar Hive y el catálogo de tablas.
  - [ ] Ingerir las fuentes en Bronze y documentar el proceso.
  - [ ] Transformar, relacionar y validar los datos de Silver; gestionar los registros no válidos.
  - [ ] Diseñar Gold y calcular KPIs que combinen fuentes.
  - [ ] Detectar anomalías y definir alertas.
  - [ ] Automatizar y supervisar los procesos con Airflow.
  - [ ] Integrar, probar y documentar el código fuente.

### Cierre
- [ ] **Semana 11+ (7 h) — Entregables y demo:** cerrar el proyecto y preparar la demo y la exposición.
