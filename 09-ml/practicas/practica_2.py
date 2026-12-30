"""Práctica 2: dos grupos claramente separados.

Enunciado: completa `agrupar` para ensamblar y escalar `x` e `y`, y ajustar KMeans
con `k=2` y `seed=42`. Devuelve las predicciones; comprueba que forman dos grupos
de seis elementos cada uno.

Ejecuta `uv run python 09-ml/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def agrupar(df):
    """Devuelve el DataFrame con la columna `prediction`."""
    raise NotImplementedError("Completa el agrupamiento KMeans")


def ejecutar(agrupar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-ml-clusters")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        filas = [(0.0, 0.0), (0.2, -0.1), (-0.2, 0.1), (0.1, 0.2), (-0.1, -0.2), (0.0, 0.3)] + [
            (10.0, 10.0), (10.2, 9.9), (9.8, 10.1), (10.1, 10.2), (9.9, 9.8), (10.0, 10.3)
        ]
        df = spark.createDataFrame(filas, "x double, y double")
        predicciones = agrupar(df)
        grupos = predicciones.groupBy("prediction").count().collect()
        assert len(grupos) == 2, "Revisa que aparezcan dos grupos"
        assert sorted(fila["count"] for fila in grupos) == [6, 6], "Revisa la separación de los grupos"
        print("Práctica superada: agrupamiento")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(agrupar)
