"""Práctica 2: atributos de un mapa convertidos en filas.

Enunciado: completa `transformar` para abrir el mapa `atributos` con `explode`,
conservar solo las entradas `talla` y devolver `pedido_id` y `valor`, ordenados por
pedido.

Ejecuta `uv run python 05-transformaciones-avanzadas/practicas/practica_2.py` desde la raíz.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transformar(df):
    """Devuelve el pedido y la talla de cada atributo."""
    raise NotImplementedError("Completa la apertura del mapa")


def ejecutar(transformar):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-transformaciones-mapa")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame(
            [(1, {"color": "azul", "talla": "M"}), (2, {"color": "rojo", "talla": "L"})],
            "pedido_id int, atributos map<string,string>",
        )
        resultado = transformar(df).collect()
        assert [(fila["pedido_id"], fila["valor"]) for fila in resultado] == [(1, "M"), (2, "L")], (
            "Revisa las claves y los valores del mapa"
        )
        print("Práctica superada: atributos en filas")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(transformar)
