"""Solución de la práctica 2: medir la calidad con Observation."""

import sys
from pathlib import Path

from pyspark.sql import Observation
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def evaluar(df):
    observacion = Observation("practica-calidad")
    invalida = F.col("ciudad").isNull() | (F.trim(F.col("ciudad")) == "")
    medido = df.observe(
        observacion,
        F.count("*").alias("filas"),
        F.sum(F.when(invalida, 1).otherwise(0)).alias("invalidas"),
    )
    medido.count()
    return observacion.get["filas"], observacion.get["invalidas"]


if __name__ == "__main__":
    ejecutar(evaluar)
