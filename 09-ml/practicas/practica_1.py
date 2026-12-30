"""Práctica 1: un pipeline de clasificación.

Enunciado: completa `entrenar` para ensamblar `x1` y `x2` en `features` y ajustar
una `LogisticRegression` con `labelCol=label`. Devuelve las predicciones sobre los
mismos datos y comprueba que aciertes al menos el 90 % de las etiquetas.

Ejecuta `uv run python 09-ml/practicas/practica_1.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def entrenar(df):
    """Devuelve el DataFrame con la columna `prediction`."""
    raise NotImplementedError("Completa el pipeline de clasificación")


def ejecutar(entrenar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-ml-clasificacion")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        filas = [
            (-2.0, -1.0, 0.0), (-1.5, -0.5, 0.0), (-1.0, -1.5, 0.0),
            (-0.5, -0.2, 0.0), (-1.2, 0.2, 0.0), (-0.8, -0.8, 0.0),
            (2.0, 1.0, 1.0), (1.5, 0.5, 1.0), (1.0, 1.5, 1.0),
            (0.5, 0.2, 1.0), (1.2, -0.2, 1.0), (0.8, 0.8, 1.0),
        ]
        df = spark.createDataFrame(filas, "x1 double, x2 double, label double")
        predicciones = entrenar(df)
        aciertos = predicciones.filter(F.col("prediction") == F.col("label")).count()
        assert aciertos / predicciones.count() >= 0.9, "Revisa el entrenamiento o las features"
        print("Práctica superada: clasificación")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(entrenar)
