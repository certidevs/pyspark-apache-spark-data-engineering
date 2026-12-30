"""Práctica 2: medir la calidad con Observation.

Enunciado: completa `evaluar` para contar las filas y las ciudades nulas o vacías
con una `Observation`. Ejecuta la transformación y devuelve `(filas, invalidas)`.

Ejecuta `uv run python 11-produccion/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def evaluar(df):
    """Devuelve el número total de filas y el número de ciudades inválidas."""
    raise NotImplementedError("Completa la observación de calidad")


def ejecutar(evaluar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-produccion-calidad")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame(
            [(1, "Madrid"), (2, None), (3, ""), (4, "Bilbao")],
            "pedido_id int, ciudad string",
        )
        filas, invalidas = evaluar(df)
        assert (filas, invalidas) == (4, 2), "Revisa las métricas de Observation"
        print("Práctica superada: calidad medida")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(evaluar)
