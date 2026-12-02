# Fuente 1: PostgreSQL `reto_ethazi` (API REST)

Responsable: Jon
Última revisión: 2 dic 2026

## 1. Acceso

| Dato | Valor |
|---|---|
| Base de datos | PostgreSQL `reto_ethazi` |
| Acceso actual | API REST en `http://127.0.0.1:3000/<tabla>` |
| Desde dónde | Solo desde dentro de `hadoop-master1` (Zeppelin). El puerto 3000 está cerrado desde fuera (comprobado 2 dic 2026). |
| Formato de respuesta | JSON (lista de objetos) |
| Extracción prevista | Con Spark (pendiente de confirmar: JDBC directo o API REST) |
| Tipo de carga | Batch |

Endpoints: `/edificios`, `/dispositivos`, `/metricas` (sin tilde), `/mediciones`.
Existe también `/sensores`, no mencionado en el enunciado (ver preguntas abiertas).

## 2. Modelo de datos

```
edificios 1 ──< N dispositivos 1 ──< N mediciones >── N 1 metricas
```

### edificios (3 filas)

| Columna | Tipo | Clave | Ejemplo |
|---|---|---|---|
| id_edificio | string | PK | E001 |
| nombre | string | | Edificio Norte |
| ubicacion | string | | Bilbao |

### dispositivos (5 filas)

| Columna | Tipo | Clave | Ejemplo |
|---|---|---|---|
| id_dispositivo | string | PK | S001 |
| id_edificio | string | FK → edificios | E001 |
| tipo | string | | Temperatura |

### metricas (3 filas)

| Columna | Tipo | Clave | Ejemplo |
|---|---|---|---|
| id_metrica | string | PK | M01 |
| nombre | string | | Temperatura |
| unidad_referencia | string | | °C |

Valores: M01 Temperatura (°C), M02 Consumo eléctrico (kWh), M03 Humedad (%).

### mediciones (más de 700 filas; se han visto hasta id 711)

| Columna | Tipo | Clave | Nulos | Ejemplo |
|---|---|---|---|---|
| id_medicion | int | PK | no | 1 |
| id_dispositivo | string | FK → dispositivos | no | S001 |
| id_metrica | string | FK → metricas | no | M01 |
| fecha | timestamp (sin zona horaria) | | no | 2026-11-17T10:00:00 |
| valor | double | | **sí** | 21.5 |
| unidad | string | | **sí** | °C |

Frecuencia: lecturas cada 15 minutos por dispositivo, con huecos
(17 nov completo, 18 nov horario parcial, 19 nov una sola tanda, 20 nov cada 15 minutos).

Relación con otras fuentes:

- `id_edificio` (E001–E003) → CSV de consumos.
- `id_dispositivo` (S001–S005) → JSONL de incidencias y Kafka (`device_id`).
- `id_metrica` (M01–M03) → Kafka (`metric`).

## 3. Problemas de calidad detectados (tabla `mediciones`)

| # | Problema | Ejemplos (id_medicion) | Cuántos (muestra) |
|---|---|---|---|
| 1 | Temperatura en Kelvin (`K`) en vez de °C | 6, 88, 373, 403, 553, 658 | 6 |
| 2 | Consumo en Wh en vez de kWh | 7, 19, 339, 362, 387, 529, 697 | 7 |
| 3 | `valor` nulo | 8, 50, 73, 118, 247, 359, 455, 461, 510, 549, 558, 593, 612, 649, 654, 657 | 16 |
| 4 | `unidad` nula | 12, 66, 391, 701 | 4 |
| 5 | Consumo negativo (−10.0, valor centinela) | 29, 179, 262, 609, 699 | 5 |
| 6 | Temperatura imposible (85 °C) | 9, 238 | 2 |
| 7 | Humedad imposible (125 %) | 10 | 1 |
| 8 | Medición duplicada (mismo dispositivo, métrica, fecha y valor) | 11 = 1 | 1 |

Las tablas `edificios`, `dispositivos` y `metricas` no presentan problemas.
No se han encontrado claves foráneas huérfanas.

## 4. Reglas de tratamiento

### Bronze

Se guarda la respuesta de la fuente tal cual, sin modificar (byte a byte),
una carpeta por tabla y fecha de ingesta.

### Silver

Se aplican en este orden:

| # | Regla | Acción |
|---|---|---|
| 1 | `unidad = 'K'` | `valor = valor - 273.15`, `unidad = '°C'` |
| 2 | `unidad = 'Wh'` | `valor = valor / 1000`, `unidad = 'kWh'` |
| 3 | `unidad` nula | Rellenar con `unidad_referencia` de su métrica |
| 4 | `valor` nulo | Cuarentena (motivo: `valor_nulo`) |
| 5 | Consumo < 0 | Cuarentena (motivo: `consumo_negativo`) |
| 6 | Temperatura fuera de rango (p. ej. < −30 o > 60 °C) | Cuarentena (motivo: `fuera_de_rango`) |
| 7 | Humedad fuera de 0–100 % | Cuarentena (motivo: `fuera_de_rango`) |
| 8 | Duplicados por (`id_dispositivo`, `id_metrica`, `fecha`) | Conservar uno (el de menor `id_medicion`) |
| 9 | FK sin correspondencia | Cuarentena (motivo: `fk_huerfana`) |
| 10 | `fecha` | Convertir a timestamp UTC |

- Las filas en cuarentena no se borran: se guardan con su motivo para poder contarlas.
- Los rangos de la regla 6 son una propuesta; se ajustarán en `configs/`.
- Los valores en cuarentena (85 °C, −10 kWh…) pueden alimentar las alertas de Gold.
- Formato: Parquet + Snappy; `mediciones` particionada por `dt` (fecha del evento).

## 5. Preguntas abiertas

1. ¿Las fechas están en UTC o en hora local?
2. ¿`mediciones` seguirá recibiendo filas durante el reto? (decide si hace falta carga incremental)
3. ¿Cómo se hará la extracción: Spark JDBC o API REST? ¿Desde dónde se ejecuta?
4. ¿Qué es `/sensores` (usa `Edificio_A` en lugar de `E001`)? ¿Entra en el reto?
5. ¿Rangos válidos de temperatura y humedad?
