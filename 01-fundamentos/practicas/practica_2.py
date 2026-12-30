"""Práctica 2: importe de las líneas válidas.

Enunciado: completa `transformar` para calcular `importe` con unidades, precio y
descuento, redondearlo a dos decimales y descartar las líneas con importe cero o
negativo. Devuelve `pedido_id` e `importe`, ordenados por `pedido_id`.

Ejecuta `uv run python 01-fundamentos/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transformar(df):
    """Devuelve las líneas válidas con su importe calculado."""
    raise NotImplementedError("Completa el cálculo y el filtro del importe")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-fundamentos-importe")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame(
            [(1, 2, 10.0, 0.1), (2, 0, 20.0, 0.0), (3, 1, 5.0, 0.2), (4, 1, -5.0, 0.0)],
            "pedido_id int, unidades int, precio double, descuento double",
        )
        resultado = transformar(df).collect()
        assert [(fila["pedido_id"], round(float(fila["importe"]), 2)) for fila in resultado] == [
            (1, 18.0),
            (3, 4.0),
        ], "Revisa el cálculo, el redondeo o el filtro"
        print("Práctica superada: importe de las líneas válidas")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
