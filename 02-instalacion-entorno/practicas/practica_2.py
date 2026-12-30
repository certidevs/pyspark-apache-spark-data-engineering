"""Práctica 2: vistas aisladas con newSession.

Enunciado: completa `aislar` para crear la vista `numeros_practica` en la sesión
inicial con tres filas y en una sesión nueva con dos. Devuelve los dos recuentos y
si ambas sesiones comparten el SparkContext.

Ejecuta `uv run python 02-instalacion-entorno/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession


def aislar(spark):
    """Devuelve `(inicial, nueva, comparte_contexto)`."""
    raise NotImplementedError("Completa la creación de las vistas aisladas")


def ejecutar(aislar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-entorno-sesiones")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        inicial, nueva, comparte = aislar(spark)
        assert (inicial, nueva) == (3, 2), "Revisa el recuento de cada vista"
        assert comparte, "Revisa que newSession conserve el SparkContext"
        print("Práctica superada: vistas aisladas")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(aislar)
