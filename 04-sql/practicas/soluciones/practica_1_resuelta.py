"""Solución de la práctica 1: productos del catálogo que nunca se venden."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def transformar(spark, ventas, catalogo):
    ventas.createOrReplaceTempView("ventas_practica")
    catalogo.createOrReplaceTempView("catalogo_practica")
    return spark.sql(
        """
        SELECT c.producto
        FROM catalogo_practica c
        LEFT ANTI JOIN ventas_practica v ON v.producto = c.producto
        ORDER BY c.producto
        """
    )


if __name__ == "__main__":
    ejecutar(transformar)
