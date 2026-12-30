"""Solución de la práctica 2: una carga Delta que puedes repetir."""

import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def cargar_merge(spark, destino):
    esquema = "pedido_id int, importe double"
    inicial = spark.createDataFrame([(1, 10.0), (2, 20.0)], esquema)
    lote = spark.createDataFrame([(2, 25.0), (3, 30.0)], esquema)
    inicial.write.format("delta").mode("overwrite").save(str(destino))
    tabla = DeltaTable.forPath(spark, str(destino))
    for _ in range(2):
        tabla.alias("existente").merge(
            lote.alias("nuevo"), "existente.pedido_id = nuevo.pedido_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    resultado = spark.read.format("delta").load(str(destino))
    totales = resultado.agg(F.count("*"), F.sum("importe")).first()
    return totales[0], totales[1]


if __name__ == "__main__":
    ejecutar(cargar_merge)
