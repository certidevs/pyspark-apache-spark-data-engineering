"""Práctica 1: leer un lote de ficheros con availableNow.

Enunciado: completa `leer_flujo` para leer los JSON de una carpeta con un esquema
explícito y escribirlos en un sink memory llamado `pedidos_practica`. Usa un checkpoint
propio y `trigger(availableNow=True)` para terminar el lote.

Ejecuta `uv run python 08-streaming/practicas/practica_1.py` desde la raíz.
"""

import json
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession


def leer_flujo(spark, entrada, checkpoint):
    """Devuelve las filas leídas desde el sink memory."""
    raise NotImplementedError("Completa el flujo de ficheros")


def ejecutar(leer_flujo):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-streaming-archivos")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as temporal:
            entrada = Path(temporal) / "entrada"
            entrada.mkdir()
            eventos = [
                {"pedido_id": 1, "canal": "Web"},
                {"pedido_id": 2, "canal": "App"},
                {"pedido_id": 3, "canal": "Web"},
            ]
            (entrada / "pedidos-01.jsonl").write_text(
                "".join(json.dumps(evento) + "\n" for evento in eventos), encoding="utf-8"
            )
            filas = leer_flujo(spark, entrada, Path(temporal) / "checkpoint")
            assert [(fila["pedido_id"], fila["canal"]) for fila in filas] == [
                (1, "Web"),
                (2, "App"),
                (3, "Web"),
            ], "Revisa el esquema o el sink del flujo"
        print("Práctica superada: lote de ficheros")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(leer_flujo)
