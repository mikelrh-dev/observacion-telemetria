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
  originales.
- **Bronze conserva el origen:** guardamos los registros tal como se reciben, sin normalizarlos
  ni corregirlos en esta capa. Las transformaciones se hacen en capas posteriores.
- **Formato de las capas procesadas:** se propone Parquet para Silver y Gold, pero el formato
  definitivo, la compresión y las particiones quedan pendientes de discusión. Bronze conservará
  los datos sin normalizarlos: los consumos mantienen el formato CSV, las incidencias el formato
  JSON y las respuestas de la API REST se serializan como JSON. Para Kafka aún falta acordar cómo
  persistir sus mensajes.
- **Partición `dt`:** particionamos por la fecha del evento, calculada en UTC, las tablas de
  eventos que lo requieran. No aplicamos esta partición automáticamente a las tablas de
  referencia.
- **Conservación de originales:** mantenemos en HDFS los datos de origen sin sobrescribirlos
  durante el procesamiento.

## Estructura

- notebooks/zeppelin/ = notas exportadas de Zeppelin, ejecutadas en el clúster Hadoop.
  Importar los archivos `.zpln` en Zeppelin; revisar y limpiar resultados antes de volver a exportar.
- src/ = lógica reutilizable si se extrae de los notebooks; Spark no se ejecuta localmente.
- dags/ = Airflow; sql/ = DDL/HQL de Hive; configs/ = umbrales y crosswalk de métricas.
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
conectado al Hive Metastore compartido. Crea una base común con tablas externas prefijadas
`bronze_`, `silver_` y `quarantine_`, cada una con `LOCATION` en su carpeta HDFS. No crea
tablas Gold todavía. El DDL registra cuatro tablas externas Bronze, siete Silver y cuatro de
cuarentena. En Bronze, las tablas exponen el contenido como `raw_record`; las fuentes CSV y JSON
mantienen sus formatos, y la respuesta de la API se serializará como JSON. La forma de persistir
los mensajes Kafka está pendiente de decisión. Silver y Quarantine están declaradas como Parquet
en el DDL; Parquet sigue siendo una propuesta para esas capas, no una decisión definitiva. Al
eliminar el registro externo en Hive, los archivos permanecen en HDFS.

## Diseño del Data Lake

El diseño separa la conservación de los datos recibidos, su validación y normalización, y su
explotación analítica. **El registro de tablas y la creación de directorios están implementados;
la ingesta y las transformaciones todavía están pendientes.** Por tanto, las descripciones de
Silver y Gold son el diseño previsto, no una afirmación de que esas capas ya contengan datos.

| Capa | Propósito y tratamiento | Formato y ubicación prevista | Estado |
| --- | --- | --- | --- |
| **Bronze** | Conservar el contenido de cada origen sin normalizarlo, para poder recuperar el dato recibido. | Ubicaciones previstas: `bronze/postgresql`, `bronze/csv`, `bronze/json` y `bronze/kafka`, bajo `/user/iabd-user7/observatorio-telemetria/`. CSV y JSON conservan sus formatos; la respuesta de la API se serializa como JSON. El formato de archivo para Kafka está pendiente de acordar. | Hay cuatro tablas externas registradas; aún no se ha implementado la carga. |
| **Silver** | Validar calidad e integridad, normalizar nombres, tipos y fechas, y relacionar las fuentes mediante identificadores comunes. Los registros no válidos se separan en cuarentena. | Se propone Parquet como formato de trabajo; falta acordar el formato definitivo, la compresión y las particiones. El diseño contempla tablas de edificios, dispositivos, métricas, mediciones históricas, consumos de energía, incidencias y telemetría; `dt` es una opción para particionar eventos. | Hay siete tablas externas registradas y cuatro tablas de cuarentena; faltan las transformaciones y la carga. |
| **Gold** | Publicar conjuntos agregados para consulta, KPIs, detección de anomalías y alertas, combinando fuentes cuando aporte valor. | Se propone Parquet, pero el formato, las tablas y las particiones quedan pendientes de discusión según los KPIs que acuerde el equipo. | No hay tablas ni procesos Gold implementados todavía. |

La ingesta prevista distingue la naturaleza de las fuentes: PostgreSQL mediante API REST se extraerá
por lotes; los archivos CSV y JSON se procesarán conforme aparezcan en HDFS; Kafka se consumirá
como flujo de mensajes. Para Kafka aún falta decidir cómo persistir esos mensajes en Bronze
(por ejemplo, si se conservará cada `value` como texto y en qué formato de archivo), además del
formato de almacenamiento de las capas. La estrategia concreta de extracción histórica e
incremental, las frecuencias y la orquestación quedan pendientes de decisión e implementación.
Airflow deberá automatizar y supervisar los procesos cuando se integre en la solución.

## Modelo de datos

### Bronze: datos de origen

Bronze conserva los registros originales sin aplicar transformaciones que impidan recuperar su
contenido. Estos ejemplos muestran los campos y valores observados en los ficheros de `docs/`;
no representan una conversión al esquema Silver.

#### Ejemplos de datos de origen

Cada ejemplo muestra explícitamente la asociación entre el nombre del campo y su valor. El
bloque del CSV se representa como objeto clave-valor para facilitar la lectura; el dato original
sigue siendo una línea CSV.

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

```json
{
  "id_registro": "4b0a7a75-954a-4ca9-9b38-7de5aff63647",
  "id_edificio": "E002",
  "fecha": "2026-11-19T19:22:30.825441",
  "consumo_kwh": 21.14,
  "coste_eur": 3.81
}
```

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

Las muestras corresponden a [`API REST.txt`](docs/API%20REST.txt),
[`consumos_20261119_192230.csv`](docs/consumos_20261119_192230.csv),
[`incidencias_20261119_192230.json`](docs/incidencias_20261119_192230.json) y
[`kafka_telemetria_ejemplo.json`](docs/kafka_telemetria_ejemplo.json).

### Silver: modelo lógico

El modelo Silver normaliza los nombres y tipos para relacionar las cuatro fuentes. El diagrama
resume las entidades principales y sus relaciones; los datos originales se conservan en Bronze.

```mermaid
erDiagram
    accTitle: Modelo entidad-relación de telemetría
    accDescr: Siete entidades de las cuatro fuentes verificadas y sus relaciones de uno a cero o muchos; los nombres de campo del dibujo original se mapean a los campos reales en la tabla siguiente.

    EDIFICIOS ||--o{ DISPOSITIVOS : "contiene"
    EDIFICIOS ||--o{ CONSUMOS_ENERGIA : "registra"
    DISPOSITIVOS ||--o{ INCIDENCIAS : "presenta"
    DISPOSITIVOS ||--o{ MEDICIONES_HISTORICAS : "genera"
    DISPOSITIVOS ||--o{ TELEMETRIA : "genera"
    METRICAS ||--o{ MEDICIONES_HISTORICAS : "describe"
    METRICAS ||--o{ TELEMETRIA : "describe"

    EDIFICIOS {
        string id_edificio PK "🔑 Identificador del edificio"
        string nombre_edificio "🏢 Nombre del edificio"
        string ubicacion "🏢 Ubicación"
    }
    DISPOSITIVOS {
        string id_dispositivo PK "🔑 Identificador del dispositivo"
        string id_edificio FK "🔗 Edificio al que pertenece"
        string tipo_dispositivo "🏷️ Tipo de dispositivo"
    }
    METRICAS {
        string id_metrica PK "🔑 Identificador de la métrica"
        string nombre_metrica "📊 Nombre de la métrica"
        string unidad_referencia "🏷️ Unidad de referencia"
    }
    MEDICIONES_HISTORICAS {
        int id_medicion PK "🔑 Identificador de la medición"
        string id_dispositivo FK "🔗 Dispositivo que mide"
        string id_metrica FK "🔗 Métrica medida"
        timestamp fecha_hora "⏰ Fecha de la medición"
        double valor "📊 Valor medido"
        string unidad "🏷️ Unidad del valor"
    }
    CONSUMOS_ENERGIA {
        string id_registro PK "🔑 Identificador del registro"
        string id_edificio FK "🔗 Edificio consumidor"
        timestamp fecha_hora "⏰ Fecha del consumo"
        double consumo_kwh "⚡ Consumo en kWh"
        double coste_eur "💰 Coste en euros"
    }
    INCIDENCIAS {
        string id_incidencia PK "🔑 Identificador de la incidencia"
        string id_dispositivo FK "🔗 Dispositivo afectado"
        timestamp fecha_hora "⏰ Fecha de la incidencia"
        string tipo_incidencia "⚠️ Tipo de incidencia"
        string gravedad "⚠️ Nivel de gravedad"
    }
    TELEMETRIA {
        string id_evento PK "🔑 Identificador del evento"
        string id_dispositivo FK "🔗 Dispositivo que emite"
        string metrica "📊 Métrica del evento"
        double valor "📊 Valor del evento"
        string unidad "🏷️ Unidad del valor"
        timestamp fecha_hora "⏰ Fecha del evento"
    }
```

![Diagrama entidad-relación de referencia](docs/ultimate_clean.jpg)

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
