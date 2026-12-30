"""Práctica 2: cambio respecto al día anterior.

Enunciado: completa `transformar` para crear la vista `totales_practica` y calcular
con SQL `LAG(total)` la diferencia respecto al día anterior de cada canal. Devuelve
`canal`, `fecha`, `total` y `cambio`, ordenados por canal y fecha.

Ejecuta `uv run python 04-sql/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession


def transformar(spark):
    """Devuelve el total diario y su cambio respecto al día anterior."""
    raise NotImplementedError("Completa la ventana LAG")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-sql-lag")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        resultado = transformar(spark).collect()
        obtenido = [
            (fila["canal"], str(fila["fecha"]), fila["total"], fila["cambio"])
            for fila in resultado
        ]
        assert obtenido == [
            ("App", "2025-01-01", 50.0, None),
            ("App", "2025-01-02", 50.0, 0.0),
            ("Web", "2025-01-01", 100.0, None),
            ("Web", "2025-01-02", 125.0, 25.0),
            ("Web", "2025-01-03", 115.0, -10.0),
        ], "Revisa la partición, el orden o el cálculo de LAG"
        print("Práctica superada: cambio diario")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
