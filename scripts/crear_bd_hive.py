#!/usr/bin/env python3
"""Crea la base del grupo enviando SQL a Hive a través de la API REST de Hue.

Credenciales por variables de entorno:
    HUE_USERNAME
    HUE_PASSWORD

La API REST de Hue debe estar habilitada en el servidor.
"""

import os
import re
import sys
import time
from pathlib import Path

import requests
from hdfs import InsecureClient
from dotenv import load_dotenv

ENV_PATH = Path(__file__).resolve().parents[1] / ".env"
load_dotenv(ENV_PATH)

HUE_URL = os.getenv("HUE_URL", "http://10.22.87.219:8888").rstrip("/")
HDFS_URL = os.getenv("HDFS_URL", "http://10.22.87.215:50070")
HUE_USERNAME = os.getenv("HUE_USERNAME")
HUE_PASSWORD = os.getenv("HUE_PASSWORD")

DATABASE = "observacion_telemetria_grupo3"
HDFS_USER = "iabd-user7"
HDFS_SHARED_GROUP = "iabd"
PROJECT_HDFS_ROOT = f"/user/{HDFS_USER}/observatorio-telemetria"
HIVE_HDFS_DIR = f"{PROJECT_HDFS_ROOT}/hive"
HDFS_LOCATION = f"{HIVE_HDFS_DIR}/{DATABASE}.db"

REQUEST_TIMEOUT_SECONDS = 30
QUERY_TIMEOUT_SECONDS = 120
POLL_INTERVAL_SECONDS = 1


def check_hue_response(response: requests.Response) -> dict:
    response.raise_for_status()
    body = response.json()
    if body.get("status", 0) != 0:
        raise RuntimeError(body.get("message", "Hue devolvió un error."))
    return body


def main() -> int:
    if not HUE_USERNAME or not HUE_PASSWORD:
        print(
            "Define las variables HUE_USERNAME y HUE_PASSWORD antes de ejecutar.",
            file=sys.stderr,
        )
        return 2

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", DATABASE):
        print(f"Nombre de base de datos no válido: {DATABASE}", file=sys.stderr)
        return 2

    location_sql = HDFS_LOCATION.replace("'", "''")
    statement = (
        f"CREATE DATABASE IF NOT EXISTS {DATABASE} "
        f"LOCATION '{location_sql}'"
    )

    # Crear explícitamente el directorio padre mediante WebHDFS.
    hdfs_client = InsecureClient(HDFS_URL, user=HDFS_USER)
    hdfs_client.makedirs(PROJECT_HDFS_ROOT)
    hdfs_client.set_acl(
        f"/user/{HDFS_USER}",
        f"group:{HDFS_SHARED_GROUP}:--x",
        clear=False,
    )
    hdfs_client.set_permission(PROJECT_HDFS_ROOT, "770")
    hdfs_client.set_acl(
        PROJECT_HDFS_ROOT,
        f"group:{HDFS_SHARED_GROUP}:rwx,"
        f"default:group:{HDFS_SHARED_GROUP}:rwx",
        clear=False,
    )
    hdfs_client.makedirs(HIVE_HDFS_DIR)
    hdfs_client.set_permission(HIVE_HDFS_DIR, "770")
    hdfs_client.set_acl(
        HIVE_HDFS_DIR,
        f"group:{HDFS_SHARED_GROUP}:rwx,"
        f"default:group:{HDFS_SHARED_GROUP}:rwx",
        clear=False,
    )
    print(f"Directorio HDFS listo: {HIVE_HDFS_DIR}")

    with requests.Session() as session:
        auth_response = session.post(
            f"{HUE_URL}/api/v1/token/auth/",
            json={"username": HUE_USERNAME, "password": HUE_PASSWORD},
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        auth_response.raise_for_status()
        access_token = auth_response.json().get("access")
        if not access_token:
            raise RuntimeError("Hue no devolvió un token de acceso.")

        headers = {"Authorization": f"Bearer {access_token}"}
        execute_response = session.post(
            f"{HUE_URL}/api/v1/editor/execute/hive",
            headers=headers,
            data={"statement": statement, "database": "default"},
            timeout=REQUEST_TIMEOUT_SECONDS,
        )
        operation = check_hue_response(execute_response)
        operation_id = operation.get("history_uuid")
        if not operation_id:
            raise RuntimeError("Hue no devolvió el identificador de la consulta.")

        deadline = time.monotonic() + QUERY_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            status_response = session.post(
                f"{HUE_URL}/api/v1/editor/check_status",
                headers=headers,
                data={"operationId": operation_id},
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            status_body = check_hue_response(status_response)
            query_status = status_body.get("query_status", {}).get("status")

            if query_status == "available":
                print(f"Base de datos lista: {DATABASE}")
                print(f"Ubicación HDFS: {HDFS_LOCATION}")
                return 0
            if query_status not in {"waiting", "running"}:
                raise RuntimeError(
                    f"La consulta Hive terminó con estado: {query_status}"
                )
            time.sleep(POLL_INTERVAL_SECONDS)

    raise TimeoutError(
        f"Hive no terminó la consulta en {QUERY_TIMEOUT_SECONDS} segundos."
    )


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (requests.RequestException, RuntimeError, TimeoutError) as error:
        print(f"Error: {error}", file=sys.stderr)
        raise SystemExit(1)
