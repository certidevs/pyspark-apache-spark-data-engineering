"""Solución de la práctica 1: lectura de un CSV con separador propio."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def leer(spark, ruta):
    return (
        spark.read.option("header", True)
        .option("sep", ";")
        .schema("pedido_id int, canal string, importe decimal(10,2)")
        .csv(str(ruta))
    )


if __name__ == "__main__":
    ejecutar(leer)
