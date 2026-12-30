"""Solución de la práctica 2: vistas aisladas con newSession."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def aislar(spark):
    spark.range(0, 3).createOrReplaceTempView("numeros_practica")
    otra = spark.newSession()
    otra.range(0, 2).createOrReplaceTempView("numeros_practica")
    inicial = spark.sql("SELECT count(*) FROM numeros_practica").first()[0]
    nueva = otra.sql("SELECT count(*) FROM numeros_practica").first()[0]
    return inicial, nueva, spark.sparkContext is otra.sparkContext


if __name__ == "__main__":
    ejecutar(aislar)
