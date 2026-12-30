from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("mayores").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")

ventas.orderBy(F.col("importe").desc()).limit(10).select(
    "pedido_id", "ciudad", "canal", "producto", "importe"
).show(10, truncate=False)
print("Mediana y percentil 99:", ventas.approxQuantile("importe", [0.5, 0.99], 0.01))
