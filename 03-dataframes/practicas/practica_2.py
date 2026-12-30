"""Práctica 2: pedidos distintos y total por categoría.

Enunciado: completa `transformar` para agrupar por `categoria`, contar los
`pedido_id` distintos como `pedidos`, sumar `importe` como `total` y ordenar por
categoría.

Ejecuta `uv run python 03-dataframes/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transformar(df):
    """Devuelve `categoria`, `pedidos` y `total`."""
    raise NotImplementedError("Completa la agregación por categoría")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-dataframes-categoria")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame(
            [
                (1, "Montaña", "Web", 10.0),
                (1, "Montaña", "Web", 5.0),
                (2, "Accesorios", "App", 20.0),
                (3, "Montaña", "Tienda", 8.0),
            ],
            "pedido_id int, categoria string, canal string, importe double",
        )
        resultado = transformar(df).collect()
        obtenido = [
            (fila["categoria"], fila["pedidos"], round(float(fila["total"]), 2))
            for fila in resultado
        ]
        assert obtenido == [("Accesorios", 1, 20.0), ("Montaña", 2, 23.0)], (
            "Revisa los pedidos distintos o los totales"
        )
        print("Práctica superada: resumen por categoría")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
