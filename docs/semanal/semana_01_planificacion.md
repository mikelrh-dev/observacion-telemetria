# Semana 1 — Planificación

## 1. Introducción

### 1.1. Descripción del reto

Actualmente, la información relativa a la monitorización energética y al estado de los edificios se encuentra fragmentada en sistemas independientes y formatos heterogéneos: datos maestros e históricos en PostgreSQL (expuestos vía API REST), eventos de telemetría en tiempo real en Apache Kafka, registros periódicos de consumo eléctrico en archivos CSV e incidencias de dispositivos en formato JSON Lines.

Al no existir una plataforma centralizada que unifique y relacione estas fuentes, resulta inviable analizar conjuntamente el comportamiento histórico y reciente de las instalaciones, detectar anomalías de forma temprana o generar indicadores fiables para la toma de decisiones. El reto consiste en diseñar e implementar una solución Big Data completa que ingeste, almacene, limpie, integre y explote toda esta información de manera automatizada.

### 1.2. Objetivos

**Objetivo general**

Diseñar, implementar y automatizar una arquitectura Big Data basada en un enfoque ELT y organizada en capas (Data Lake: Bronze, Silver y Gold) que permita centralizar la telemetría de los edificios, garantizar la calidad del dato, detectar situaciones anómalas y ofrecer indicadores de negocio.

**Objetivos específicos**

- **Ingesta heterogénea:** Integrar datos batch (API REST, CSV y JSONL en HDFS) y en tiempo real (Kafka) conservando intactos los datos originales en la capa Bronze.
- **Calidad y normalización:** Implementar procesos distribuidos en Apache Spark para limpiar, deduplicar, tipar y estandarizar unidades y fechas en la capa Silver, aislando los registros corruptos para su auditoría.
- **Modelo unificado y consulta:** Estructurar y exponer los datos procesados mediante Apache Hive y Spark SQL para facilitar el cruce entre fuentes.
- **Explotación y alertas:** Construir la capa Gold combinando múltiples orígenes para calcular KPIs energéticos y detectar incidencias o comportamientos anómalos.
- **Orquestación y fiabilidad:** Automatizar el flujo completo de extremo a extremo con Apache Airflow, incorporando control de errores y recuperación ante fallos.

### 1.3. Organización del equipo

El proyecto es desarrollado por el Grupo 3, formado por Alexander Garcia, Mikel Romero, Xabier Torrubia y Jon Fernandez. Para coordinar el trabajo y garantizar la trazabilidad del código y las tareas, utilizamos el repositorio de GitHub y el tablero Kanban de GitHub Projects enlazados en la portada.

La carga de trabajo se divide en una fase en paralelo por origen de datos (hasta completar la capa Silver y sus tablas en Hive) y una fase conjunta para la arquitectura, el cruce en Gold, la orquestación en Airflow y la defensa global.

| Integrante | Responsabilidad principal (Ingesta → Bronze → Silver) | Tareas compartidas |
|---|---|---|
| Alexander Garcia | KAFKA | Diseño de arquitectura, contrato de datos, KPIs/alertas en Gold, integración en Airflow y documentación global. |
| Mikel Romero | JSON | Diseño de arquitectura, contrato de datos, KPIs/alertas en Gold, integración en Airflow y documentación global. |
| Xabier Torrubia | CSV | Diseño de arquitectura, contrato de datos, KPIs/alertas en Gold, integración en Airflow y documentación global. |
| Jon Fernandez | API REST (PostgreSQL) | Diseño de arquitectura, contrato de datos, KPIs/alertas en Gold, integración en Airflow y documentación global. |
