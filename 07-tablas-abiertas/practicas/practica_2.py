"""Práctica 2: una carga Delta que puedes repetir.

Enunciado: completa `cargar_merge` para crear una tabla Delta, aplicar un MERGE con
`pedido_id` como clave y repetir el mismo MERGE. Devuelve el número de filas y la
suma de importes después de las dos ejecuciones.

Ejecuta `uv run python 07-tablas-abiertas/practicas/practica_2.py` desde la raíz.
"""

import tempfile
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def cargar_merge(spark, destino):
    """Devuelve `(filas, importe_total)` tras repetir el MERGE."""
    raise NotImplementedError("Completa la carga y el MERGE idempotente")


def ejecutar(cargar_merge):
    spark = configure_spark_with_delta_pip(
        SparkSession.builder.master("local[2]")
        .appName("practica-tablas-merge")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
    ).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as temporal:
            filas, total = cargar_merge(spark, Path(temporal) / "pedidos")
            assert filas == 3, "Revisa que el MERGE no duplique pedidos"
            assert round(float(total), 2) == 65.0, "Revisa las actualizaciones e inserciones"
        print("Práctica superada: MERGE repetible")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(cargar_merge)
