"""Comprueba el entorno de Iceberg: Spark, los datos y una tabla con su historial.

    cd iceberg
    uv run comprobar.py
"""
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession

AQUI = Path(__file__).resolve().parent

spark = (
    SparkSession.builder.appName("comprobar-iceberg")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.brujula", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.brujula.type", "hadoop")
    .config("spark.sql.catalog.brujula.warehouse", str(AQUI / "almacen"))
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Spark:", pyspark.__version__)

pedidos = spark.read.csv(
    str(AQUI.parent / "datos/pedidos.csv"),
    header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, canal string, estado string",
    timestampFormat="yyyy-MM-dd HH:mm",
)
pedidos.createOrReplaceTempView("pedidos_csv")
spark.sql(
    "CREATE OR REPLACE TABLE brujula.tienda.comprobacion USING iceberg "
    "PARTITIONED BY (month(fecha)) AS SELECT * FROM pedidos_csv"
)
spark.sql("SELECT count(*) AS pedidos FROM brujula.tienda.comprobacion").show()
versiones = spark.sql("SELECT * FROM brujula.tienda.comprobacion.history").count()
print(f"Tabla Iceberg escrita en iceberg/almacen. Versiones en su historial: {versiones}")
print("Todo funciona.")
spark.stop()
