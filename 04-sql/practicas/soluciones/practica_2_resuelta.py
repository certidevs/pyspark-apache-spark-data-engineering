"""Solución de la práctica 2: cambio respecto al día anterior."""

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def transformar(spark):
    spark.createDataFrame(
        [
            (date(2025, 1, 1), "Web", 100.0),
            (date(2025, 1, 2), "Web", 125.0),
            (date(2025, 1, 3), "Web", 115.0),
            (date(2025, 1, 1), "App", 50.0),
            (date(2025, 1, 2), "App", 50.0),
        ],
        "fecha date, canal string, total double",
    ).createOrReplaceTempView("totales_practica")
    return spark.sql(
        """
        SELECT canal, fecha, total,
               total - LAG(total) OVER (PARTITION BY canal ORDER BY fecha) AS cambio
        FROM totales_practica
        ORDER BY canal, fecha
        """
    )


if __name__ == "__main__":
    ejecutar(transformar)
