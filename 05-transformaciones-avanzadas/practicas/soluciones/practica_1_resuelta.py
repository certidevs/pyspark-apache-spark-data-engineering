"""Solución de la práctica 1: limpieza de una exportación con errores."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def limpiar(df):
    fecha = F.coalesce(
        F.try_to_date(F.col("fecha"), "dd/MM/yyyy"),
        F.try_to_date(F.col("fecha"), "yyyy-MM-dd"),
    )
    importe = F.regexp_replace(F.col("importe"), r"[^0-9,.-]", "")
    importe = F.regexp_replace(importe, ",", ".").try_cast("decimal(10,2)")
    return (
        df.select(
            F.col("pedido_id").try_cast("int").alias("pedido_id"),
            fecha.alias("fecha"),
            F.initcap(F.trim(F.col("ciudad"))).alias("ciudad"),
            importe.alias("importe"),
        )
        .filter(F.col("fecha").isNotNull() & F.col("importe").isNotNull())
        .orderBy("pedido_id")
    )


if __name__ == "__main__":
    ejecutar(limpiar)
