"""Práctica 1: una transformación con pruebas.

Enunciado: completa `limpiar` para convertir `pedido_id` a entero e `importe` a
`decimal(10,2)` sin hacer fallar la fila, y descartar las conversiones nulas. Las
comprobaciones comparan filas y esquema con las utilidades de pytest de PySpark.

Ejecuta `uv run python 11-produccion/practicas/practica_1.py` desde la raíz.
"""

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StructField, StructType
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual


def limpiar(df):
    """Devuelve las filas con conversiones válidas."""
    raise NotImplementedError("Completa la conversión segura")


def ejecutar(limpiar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-produccion-pruebas")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        entrada = spark.createDataFrame(
            [("1", "10,50"), ("2", "N/D"), ("3", "20.00")],
            "pedido_id string, importe string",
        )
        resultado = limpiar(entrada)
        esperado = spark.createDataFrame(
            [(1, Decimal("10.50")), (3, Decimal("20.00"))],
            "pedido_id int, importe decimal(10,2)",
        )
        assertDataFrameEqual(resultado, esperado, checkRowOrder=False)
        assertSchemaEqual(
            resultado.schema,
            StructType(
                [
                    StructField("pedido_id", IntegerType(), True),
                    StructField("importe", DecimalType(10, 2), True),
                ]
            ),
            ignoreNullable=False,
        )
        print("Práctica superada: transformación probada")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(limpiar)
