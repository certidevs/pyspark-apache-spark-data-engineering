"""Práctica 1: total de importes por canal con RDD.

Enunciado: completa `transformar` para convertir cada tupla en `(canal, importe)`,
hacer `reduceByKey` y devolver la lista ordenada por canal.

Ejecuta `uv run python 10-rdds/practicas/practica_1.py` desde la raíz.
"""

from pyspark.sql import SparkSession


def transformar(rdd):
    """Devuelve una lista de `(canal, total)`."""
    raise NotImplementedError("Completa la agregación con reduceByKey")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-rdds-suma")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        rdd = spark.sparkContext.parallelize(
            [(1, "Web", 10.0), (2, "App", 20.0), (3, "Web", 5.5)], 2
        )
        resultado = transformar(rdd)
        assert resultado == [("App", 20.0), ("Web", 15.5)], "Revisa las claves o los totales"
        print("Práctica superada: suma con RDD")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
