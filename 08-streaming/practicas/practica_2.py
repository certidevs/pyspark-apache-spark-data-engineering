"""Práctica 2: ventanas de un flujo con watermark.

Enunciado: completa `agrupar_flujo` para aplicar un watermark, descartar el evento
`control` después del watermark y contar por ventana de cinco minutos y canal.
Usa `foreachBatch` para recoger las filas y `availableNow` para terminar.

Ejecuta `uv run python 08-streaming/practicas/practica_2.py` desde la raíz.
"""

import json
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession


def agrupar_flujo(spark, entrada, checkpoint):
    """Devuelve las filas de las ventanas generadas."""
    raise NotImplementedError("Completa las ventanas y el watermark")


def ejecutar(agrupar_flujo):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-streaming-ventanas")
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
                {"pedido_id": 1, "fecha": "2025-01-01T10:00:00+01:00", "canal": "Web"},
                {"pedido_id": 2, "fecha": "2025-01-01T10:01:00+01:00", "canal": "Web"},
                {"pedido_id": 3, "fecha": "2025-01-01T10:06:00+01:00", "canal": "App"},
                {"pedido_id": 4, "fecha": "2025-01-01T10:07:00+01:00", "canal": "App"},
                {"pedido_id": 99, "fecha": "2025-01-01T11:00:00+01:00", "canal": "control"},
            ]
            (entrada / "eventos.jsonl").write_text(
                "".join(json.dumps(evento) + "\n" for evento in eventos), encoding="utf-8"
            )
            filas = agrupar_flujo(spark, entrada, Path(temporal) / "checkpoint")
            assert len(filas) == 2, f"Revisa que las dos ventanas se cierran: {filas}"
            assert sorted((fila["canal"], fila["count"]) for fila in filas) == [
                ("App", 2),
                ("Web", 2),
            ], "Revisa el filtro del control y los recuentos"
        print("Práctica superada: ventanas con watermark")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(agrupar_flujo)
