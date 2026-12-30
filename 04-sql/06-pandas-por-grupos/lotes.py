import pandas as pd
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("lotes")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    "datos/ventas.csv", header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, "
    "categoria string, producto string, unidades int, "
    "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)


def tamanos(lotes):
    for df in lotes:
        yield pd.DataFrame({"filas": [len(df)]})


print("Particiones:", ventas.rdd.getNumPartitions())
ventas.mapInPandas(tamanos, schema="filas int").show()
spark.stop()
