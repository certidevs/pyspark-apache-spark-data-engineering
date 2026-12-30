"""Descarga los datos de Brújula y MovieLens del curso.

Ejecuta desde la raíz del repositorio:

    uv run python datos/descargar.py

Solo se copian los ficheros de datos necesarios. Los ZIP y los programas del
proyecto original no se guardan en el repositorio.
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time
import zipfile
from pathlib import Path, PurePosixPath

import requests

URL = "https://files.certidevs.com/downloads/4c866d9ba941b013/brujula-pyspark-apache-spark.zip"
URL_MOVIELENS = "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
AQUI = Path(__file__).resolve().parent
PREFIJO = "brujula-spark/datos/"
PREFIJO_MOVIELENS = "ml-latest-small/"
FICHEROS = [
    "clientes.csv",
    "eventos_web.jsonl",
    "exportacion_pedidos.csv",
    "lineas_pedido.csv",
    "opiniones.csv",
    "pedidos.csv",
    "productos.csv",
    "ventas.csv",
    *(f"flujo/pagos/pagos-{n:02}.jsonl" for n in range(1, 9)),
    *(f"flujo/pedidos/pedidos-{n:02}.jsonl" for n in range(1, 10)),
]
TODOS = [*FICHEROS, "ratings.csv"]


def faltan() -> list[str]:
    return [nombre for nombre in TODOS if not (AQUI / nombre).is_file()]


def copiar_zip(url: str, zip_path: Path, prefijo: str, ficheros: list[str]) -> None:
    """Copia solo los ficheros de datos indicados de un ZIP público."""
    with requests.get(url, timeout=120, stream=True) as respuesta:
        respuesta.raise_for_status()
        with zip_path.open("wb") as destino:
            for bloque in respuesta.iter_content(chunk_size=1024 * 1024):
                if bloque:
                    destino.write(bloque)
    with zipfile.ZipFile(zip_path) as archivo:
        for entrada in archivo.infolist():
            if not entrada.filename.startswith(prefijo):
                continue
            relativa = PurePosixPath(entrada.filename[len(prefijo) :])
            if relativa.is_absolute() or ".." in relativa.parts:
                sys.exit(f"Ruta no segura en el ZIP: {entrada.filename}")
            if relativa.as_posix() not in ficheros:
                continue
            destino = AQUI.joinpath(*relativa.parts)
            destino.parent.mkdir(parents=True, exist_ok=True)
            with archivo.open(entrada) as origen, destino.open("wb") as salida:
                shutil.copyfileobj(origen, salida)
            # Structured Streaming lee los ficheros por fecha: se conserva la del ZIP
            fecha = time.mktime((*entrada.date_time, 0, 0, -1))
            os.utime(destino, (fecha, fecha))
            print(f"  {destino.relative_to(AQUI.parent)}")


def descargar() -> None:
    """Descarga los dos ZIP a carpeta temporal y copia solo sus datos."""
    with tempfile.TemporaryDirectory(prefix="brujula-pyspark-") as temporal:
        zip_path = Path(temporal) / "brujula.zip"
        print("Descargando los datos de Brújula...")
        copiar_zip(URL, zip_path, PREFIJO, FICHEROS)
        movielens_path = Path(temporal) / "movielens.zip"
        print("Descargando los datos de MovieLens...")
        copiar_zip(URL_MOVIELENS, movielens_path, PREFIJO_MOVIELENS, ["ratings.csv"])


def main() -> None:
    if faltan():
        descargar()
    pendientes = faltan()
    if pendientes:
        sys.exit("Faltan ficheros de datos: " + ", ".join(pendientes))
    print(f"Listo: {len(TODOS)} ficheros en datos/.")


if __name__ == "__main__":
    main()
