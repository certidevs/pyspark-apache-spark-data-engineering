"""Solución de la práctica 1: corregir un mes sin borrar los demás."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def cargar_y_corregir(spark, csv, salida):
    esquema = "pedido_id int, fecha date, unidades int, importe decimal(10,2)"
    ventas = spark.read.option("header", True).schema(esquema).csv(str(csv))
    ventas = ventas.withColumns({"anio": F.year("fecha"), "mes": F.month("fecha")})
    ventas.write.mode("overwrite").partitionBy("anio", "mes").parquet(str(salida))

    enero = ventas.filter((F.year("fecha") == 2024) & (F.month("fecha") == 1))
    enero = enero.withColumns(
        {"anio": F.lit(2024), "mes": F.lit(1), "unidades": F.col("unidades") + 1}
    )
    enero.write.mode("overwrite").option("partitionOverwriteMode", "dynamic").partitionBy(
        "anio", "mes"
    ).parquet(str(salida))

    total = spark.read.parquet(str(salida))
    unidades_enero = total.filter((F.col("anio") == 2024) & (F.col("mes") == 1)).agg(
        F.sum("unidades")
    ).first()[0]
    unidades_febrero = total.filter((F.col("anio") == 2024) & (F.col("mes") == 2)).agg(
        F.sum("unidades")
    ).first()[0]
    return total.count(), unidades_enero, unidades_febrero


if __name__ == "__main__":
    ejecutar(cargar_y_corregir)
