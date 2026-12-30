"""Solución de la práctica 1: una sesión con tu configuración."""

import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def configurar():
    return (
        SparkSession.builder.master("local[1]")
        .appName("practica-entorno-configuracion")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "11")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


if __name__ == "__main__":
    ejecutar(configurar)
