"""Práctica 1: corregir un mes sin borrar los demás.

Enunciado: completa `cargar_y_corregir` para escribir las ventas en Parquet
particionadas por año y mes y después sobrescribir solo enero de 2024 con una
unidad más por línea, usando `partitionOverwriteMode=dynamic`.

Ejecuta `uv run python 07-tablas-abiertas/practicas/practica_1.py` desde la raíz.
"""

import tempfile
from pathlib import Path

from pyspark.sql import SparkSession


def cargar_y_corregir(spark, csv, salida):
    """Devuelve `(total, unidades_de_enero, unidades_de_febrero)`."""
    raise NotImplementedError("Completa la escritura y la corrección dinámica")


def ejecutar(cargar_y_corregir):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-tablas-particiones")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as temporal:
            csv = Path(temporal) / "ventas.csv"
            salida = Path(temporal) / "ventas"
            csv.write_text(
                "pedido_id,fecha,unidades,importe\n"
                "1,2024-01-05,2,10.00\n"
                "2,2024-01-10,1,20.00\n"
                "3,2024-02-01,3,30.00\n"
                "4,2024-02-02,1,40.00\n",
                encoding="utf-8",
            )
            total, enero, febrero = cargar_y_corregir(spark, csv, salida)
            assert total == 4, "Revisa que el modo dinámico conserve los otros meses"
            assert enero == 5, "Revisa la corrección de enero"
            assert febrero == 4, "Revisa que febrero no cambia"
        print("Práctica superada: corrección por particiones")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(cargar_y_corregir)
