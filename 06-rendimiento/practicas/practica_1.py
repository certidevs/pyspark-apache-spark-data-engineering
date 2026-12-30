"""Práctica 1: join con una tabla pequeña difundida.

Enunciado: completa `transformar` para unir los pedidos con los productos usando
`F.broadcast` en la tabla de productos. Devuelve `pedido_id`, `nombre` y `unidades`,
ordenados por pedido, y comprueba que el plan usa un join BroadcastHashJoin.

Ejecuta `uv run python 06-rendimiento/practicas/practica_1.py` desde la raíz.
"""

import io
from contextlib import redirect_stdout

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transformar(pedidos, productos):
    """Devuelve los pedidos con el nombre del producto."""
    raise NotImplementedError("Completa el join con broadcast")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-rendimiento-broadcast")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        # Sin umbral automático, Spark solo difunde la tabla si se lo pides tú
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        pedidos = spark.createDataFrame(
            [(1, 10, 2), (2, 20, 1)], "pedido_id int, producto_id int, unidades int"
        )
        productos = spark.createDataFrame(
            [(10, "mapa"), (20, "botiquin")], "producto_id int, nombre string"
        )
        resultado = transformar(pedidos, productos)
        assert [(fila["pedido_id"], fila["nombre"]) for fila in resultado.orderBy("pedido_id").collect()] == [
            (1, "mapa"),
            (2, "botiquin"),
        ], "Revisa las columnas del join"
        plan = io.StringIO()
        with redirect_stdout(plan):
            resultado.explain(True)
        assert "BroadcastHashJoin" in plan.getvalue(), "Revisa que uses F.broadcast"
        print("Práctica superada: join difundido")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
