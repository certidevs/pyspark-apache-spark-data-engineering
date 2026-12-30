"""Práctica 2: persistir un RDD transformado.

Enunciado: completa `transformar` para duplicar cada valor con `map`, guardar el
RDD con `StorageLevel.MEMORY_AND_DISK` y devolver su recuento, número de particiones
y nivel de almacenamiento. Libera la caché antes de terminar.

Ejecuta `uv run python 10-rdds/practicas/practica_2.py` desde la raíz.
"""

from pyspark import StorageLevel
from pyspark.sql import SparkSession


def transformar(rdd):
    """Devuelve `(recuento, particiones, nivel)`."""
    raise NotImplementedError("Completa la persistencia del RDD")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-rdds-cache")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        rdd = spark.sparkContext.parallelize([1, 2, 3, 4], 2)
        recuento, particiones, nivel = transformar(rdd)
        assert recuento == 4, "Revisa el mapa aplicado"
        assert particiones == 2, "Revisa las particiones"
        assert nivel == StorageLevel.MEMORY_AND_DISK, "Revisa el nivel de persistencia"
        print("Práctica superada: RDD persistido")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
