"""Solución de la práctica 1: leer un lote de ficheros con availableNow."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def leer_flujo(spark, entrada, checkpoint):
    consulta = (
        spark.readStream.schema("pedido_id int, canal string")
        .json(str(entrada))
        .writeStream.format("memory")
        .queryName("pedidos_practica")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    try:
        consulta.processAllAvailable()
        return spark.sql(
            "SELECT pedido_id, canal FROM pedidos_practica ORDER BY pedido_id"
        ).collect()
    finally:
        consulta.stop()


if __name__ == "__main__":
    ejecutar(leer_flujo)
