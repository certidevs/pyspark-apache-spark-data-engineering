"""Práctica 1: una sesión con tu configuración.

Enunciado: completa `configurar` para crear una sesión local de un hilo, con zona
horaria UTC y once particiones de shuffle. Comprueba los valores con `spark.conf`.

Ejecuta `uv run python 02-instalacion-entorno/practicas/practica_1.py` desde la raíz.
"""

from pyspark.sql import SparkSession


def configurar():
    """Devuelve la sesión configurada que vas a usar."""
    raise NotImplementedError("Completa la configuración de la sesión")


def ejecutar(configurar):
    spark = configurar()
    try:
        assert spark.sparkContext.master == "local[1]", "Revisa el master local"
        assert spark.conf.get("spark.sql.session.timeZone") == "UTC", "Revisa la zona horaria"
        assert spark.conf.get("spark.sql.shuffle.partitions") == "11", "Revisa las particiones"
        print("Práctica superada: sesión configurada")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(configurar)
