"""Práctica 1: limpieza de una exportación con errores.

Enunciado: completa `limpiar` para leer fechas en los formatos `dd/MM/yyyy` y
`yyyy-MM-dd`, normalizar la ciudad y convertir importes como `18,90 €`. Aparta las
filas sin fecha o sin importe válido y devuelve las restantes ordenadas por pedido.

Ejecuta `uv run python 05-transformaciones-avanzadas/practicas/practica_1.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def limpiar(df):
    """Devuelve `pedido_id`, `fecha`, `ciudad` e `importe` válidos."""
    raise NotImplementedError("Completa la limpieza de fechas e importes")


def ejecutar(limpiar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-transformaciones-limpieza")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame(
            [
                ("1", "01/02/2025", " MADRID ", "18,90 €"),
                ("2", "2025-02-02", "girona", "20.00"),
                ("3", "fecha mala", "Bilbao", "N/D"),
            ],
            "pedido_id string, fecha string, ciudad string, importe string",
        )
        resultado = limpiar(df).collect()
        obtenido = [
            (fila["pedido_id"], str(fila["fecha"]), fila["ciudad"], round(float(fila["importe"]), 2))
            for fila in resultado
        ]
        assert obtenido == [
            (1, "2025-02-01", "Madrid", 18.90),
            (2, "2025-02-02", "Girona", 20.0),
        ], "Revisa las fechas, la ciudad o el importe"
        print("Práctica superada: exportación limpia")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(limpiar)
