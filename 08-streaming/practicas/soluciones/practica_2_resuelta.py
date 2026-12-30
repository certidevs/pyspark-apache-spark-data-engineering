"""Solución de la práctica 2: ventanas de un flujo con watermark."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def agrupar_flujo(spark, entrada, checkpoint):
    flujo = (
        spark.readStream.schema("pedido_id int, fecha timestamp, canal string")
        .json(str(entrada))
        .withWatermark("fecha", "0 minutes")
        .filter(F.col("canal") != "control")
    )
    ventanas = flujo.groupBy(
        F.window("fecha", "5 minutes").alias("ventana"), "canal"
    ).count()
    filas = []

    def guardar(lote, _):
        filas.extend(lote.collect())

    consulta = (
        ventanas.writeStream.outputMode("update")
        .foreachBatch(guardar)
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    try:
        consulta.processAllAvailable()
    finally:
        consulta.stop()
    return filas


if __name__ == "__main__":
    ejecutar(agrupar_flujo)
