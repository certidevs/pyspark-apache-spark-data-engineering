"""Solución de la práctica 2: atributos de un mapa convertidos en filas."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def transformar(df):
    return (
        df.select("pedido_id", F.explode("atributos").alias("clave", "valor"))
        .filter(F.col("clave") == "talla")
        .select("pedido_id", "valor")
        .orderBy("pedido_id")
    )


if __name__ == "__main__":
    ejecutar(transformar)
