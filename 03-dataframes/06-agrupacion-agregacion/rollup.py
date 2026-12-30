from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("rollup").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
)
ventas = spark.read.schema(esquema).option("header", True).csv("datos/ventas.csv")

detalles = ventas.rollup("canal", "categoria").agg(
    F.sum("importe").alias("total"), F.grouping_id().alias("nivel")
)
detalles = detalles.withColumn(
    "tipo",
    F.when(F.col("nivel") == 0, "canal y categoria")
    .when(F.col("nivel") == 1, "solo canal")
    .otherwise("total general"),
)
detalles.orderBy(
    F.col("canal").asc_nulls_last(), F.col("categoria").asc_nulls_last()
).show(30)
