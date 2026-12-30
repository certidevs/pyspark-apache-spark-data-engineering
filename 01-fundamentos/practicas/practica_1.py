"""Práctica 1: resumen de ventas por canal.

Enunciado: completa `transformar` para que devuelva una fila por canal, con el
número de líneas y la suma de `importe`. Ordena el resultado por `canal`.

Ejecuta `uv run python 01-fundamentos/practicas/practica_1.py` desde la raíz.
Las comprobaciones fallan hasta que completes la función.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transformar(df):
    """Devuelve `canal`, `lineas` y `total`, ordenados por canal."""
    raise NotImplementedError("Completa la agregación por canal")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-fundamentos-resumen")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame(
            [(1, "Web", 10.0), (2, "App", 20.0), (3, "Web", 5.5), (4, "Tienda", 8.0)],
            "pedido_id int, canal string, importe double",
        )
        resultado = transformar(df).collect()
        totales = {
            fila["canal"]: (fila["lineas"], float(fila["total"]))
            for fila in resultado
        }
        assert totales == {"App": (1, 20.0), "Tienda": (1, 8.0), "Web": (2, 15.5)}, (
            "Revisa el número de líneas y el total de cada canal"
        )
        assert [fila["canal"] for fila in resultado] == ["App", "Tienda", "Web"], (
            "Revisa el orden por canal"
        )
        print("Práctica superada: resumen por canal")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
