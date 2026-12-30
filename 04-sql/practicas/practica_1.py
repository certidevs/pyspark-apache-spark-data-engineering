"""Práctica 1: productos del catálogo que nunca se venden.

Enunciado: completa `transformar` para registrar las vistas `ventas_practica` y
`catalogo_practica`, y usar SQL con `LEFT ANTI JOIN` para devolver los productos
que no tienen ventas, ordenados por nombre.

Ejecuta `uv run python 04-sql/practicas/practica_1.py` desde la raíz.
"""

from pyspark.sql import SparkSession


def transformar(spark, ventas, catalogo):
    """Devuelve una columna `producto` con los productos sin ventas."""
    raise NotImplementedError("Completa la consulta LEFT ANTI JOIN")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-sql-productos")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        ventas = spark.createDataFrame(
            [(1, "mapa"), (1, "mapa"), (2, "chaqueta")],
            "pedido_id int, producto string",
        )
        catalogo = spark.createDataFrame(
            [("mapa",), ("botiquin",), ("chaqueta",)], "producto string"
        )
        resultado = transformar(spark, ventas, catalogo).collect()
        assert [fila["producto"] for fila in resultado] == ["botiquin"], (
            "Revisa los productos que no tienen ventas"
        )
        print("Práctica superada: productos sin ventas")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
