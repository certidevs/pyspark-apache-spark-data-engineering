"""Práctica 2: detectar una clave dominante y repartirla.

Enunciado: completa `transformar` para calcular la proporción de filas que tiene la
clave `cliente_id` más frecuente y devolver también el DataFrame repartido por esa
columna en cuatro particiones.

Ejecuta `uv run python 06-rendimiento/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transformar(df):
    """Devuelve `(proporcion_maxima, df_repartido)`."""
    raise NotImplementedError("Completa la medición de la clave dominante")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-rendimiento-sesgo")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        filas = [(1, i) for i in range(8)] + [(2, i) for i in range(2)]
        df = spark.createDataFrame(filas, "cliente_id int, pedido_id int")
        proporcion, repartido = transformar(df)
        assert round(proporcion, 2) == 0.8, "Revisa la proporción de la clave dominante"
        assert repartido.rdd.getNumPartitions() == 4, "Revisa el número de particiones"
        print("Práctica superada: clave dominante medida")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
