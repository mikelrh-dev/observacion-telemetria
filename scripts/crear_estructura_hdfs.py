#!/usr/bin/env python3
"""Crea la estructura del proyecto usando la API WebHDFS."""

from hdfs import InsecureClient

HDFS_URL = "http://10.22.87.215:50070"
USUARIO = "iabd-user7"
GRUPO_COMPARTIDO = "iabd"
RUTA_BASE = f"/user/{USUARIO}/observatorio-telemetria"

DIRECTORIOS = (
    # Bronze: datos originales, organizados por fuente.
    "bronze",
    "bronze/postgresql",
    "bronze/csv",
    "bronze/jsonl",
    "bronze/kafka",
    # Quarantine organized by source.
    "quarantine",
    "quarantine/postgresql",
    "quarantine/csv",
    "quarantine/jsonl",
    "quarantine/kafka",
    # Silver: datos limpios y normalizados por entidad.
    "silver",
    "silver/dispositivos",
    "silver/metricas",
    "silver/mediciones_historicas",
    "silver/consumos_energia",
    "silver/incidencias",
    "silver/telemetria",
    # Gold: datasets preparados para análisis.
    "gold",
    # Hive: ubicación de las bases de datos del proyecto.
    "hive",
)


def preparar_directorio_compartido(client: InsecureClient, ruta: str) -> None:
    """Da acceso al propietario y al grupo, y propaga ACL al crear hijos."""
    client.set_permission(ruta, "770")
    client.set_acl(
        ruta,
        f"group:{GRUPO_COMPARTIDO}:rwx,"
        f"default:group:{GRUPO_COMPARTIDO}:rwx",
        clear=False,
    )


def main() -> None:
    client = InsecureClient(HDFS_URL, user=USUARIO)
    print(f"Destino HDFS: {RUTA_BASE}")

    # Permite al grupo atravesar el home, sin permitirle listar su contenido.
    client.makedirs(RUTA_BASE)
    home_usuario = f"/user/{USUARIO}"
    client.set_acl(
        home_usuario,
        f"group:{GRUPO_COMPARTIDO}:--x",
        clear=False,
    )
    preparar_directorio_compartido(client, RUTA_BASE)

    for directorio in DIRECTORIOS:
        ruta = f"{RUTA_BASE}/{directorio}"
        client.makedirs(ruta)
        preparar_directorio_compartido(client, ruta)
        print(f"OK {ruta}")

    print(
        "Estructura creada. Grupo "
        f"{GRUPO_COMPARTIDO}: rwx en el proyecto; ACL predeterminada en subdirectorios."
    )


if __name__ == "__main__":
    main()
