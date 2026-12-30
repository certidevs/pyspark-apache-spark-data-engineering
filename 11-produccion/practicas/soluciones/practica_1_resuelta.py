"""Solución de la práctica 1: una transformación con pruebas."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def limpiar(df):
    return (
        df.select(
            F.col("pedido_id").try_cast("int").alias("pedido_id"),
            F.regexp_replace(F.col("importe"), ",", ".")
            .try_cast("decimal(10,2)")
            .alias("importe"),
        )
        .filter(F.col("pedido_id").isNotNull() & F.col("importe").isNotNull())
    )


if __name__ == "__main__":
    ejecutar(limpiar)
