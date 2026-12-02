#!/usr/bin/env python3
"""Crea la estructura del proyecto usando la API WebHDFS."""

from hdfs import InsecureClient

HDFS_URL = "http://10.22.87.215:50070"
USUARIO = "iabd-user7"
RUTA_BASE = f"/user/{USUARIO}/observatorio-telemetria"

DIRECTORIOS = (
    # Bronze: datos originales, organizados por fuente.
    "bronze/postgresql",
    "bronze/csv",
    "bronze/jsonl",
    "bronze/kafka",
    # Quarantine organized by source.
    "quarantine/postgresql",
    "quarantine/csv",
    "quarantine/jsonl",
    "quarantine/kafka",
    # Silver: datos limpios y normalizados por entidad.
    "silver/dispositivos",
    "silver/metricas",
    "silver/mediciones_historicas",
    "silver/consumos_energia",
    "silver/incidencias",
    "silver/telemetria",
    # Gold: datasets preparados para análisis.
    "gold",
)


def main() -> None:
    client = InsecureClient(HDFS_URL, user=USUARIO)
    print(f"Destino HDFS: {RUTA_BASE}")

    for directorio in DIRECTORIOS:
        ruta = f"{RUTA_BASE}/{directorio}"
        client.makedirs(ruta)
        print(f"OK {ruta}")

    print("Estructura creada correctamente.")


if __name__ == "__main__":
    main()
