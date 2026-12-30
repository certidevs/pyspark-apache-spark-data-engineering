"""Práctica 1: lectura de un CSV con separador propio.

Enunciado: completa `leer` para leer el CSV con `header`, separador `;` y el
esquema `pedido_id int, canal string, importe decimal(10,2)`. Devuelve el DataFrame.

Ejecuta `uv run python 03-dataframes/practicas/practica_1.py` desde la raíz.
"""

import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def leer(spark, ruta):
    """Devuelve las ventas leídas con el esquema declarado."""
    raise NotImplementedError("Completa la lectura del CSV")


def ejecutar(leer):
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("practica-dataframes-lectura")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with tempfile.TemporaryDirectory() as temporal:
            ruta = Path(temporal) / "ventas.csv"
            ruta.write_text(
                "pedido_id;canal;importe\n1;Web;10.50\n2;App;20.00\n3;Web;15.00\n",
                encoding="utf-8",
            )
            df = leer(spark, ruta)
            assert df.count() == 3, "Revisa las filas leídas"
            assert df.schema["importe"].dataType.simpleString() == "decimal(10,2)", (
                "Revisa el tipo de importe"
            )
            total = df.agg(F.sum("importe")).first()[0]
            assert round(float(total), 2) == 45.5, "Revisa la suma de importes"
        print("Práctica superada: lectura con esquema")
    finally:
        spark.stop()


if __name__ == "__main__":
    ejecutar(leer)
