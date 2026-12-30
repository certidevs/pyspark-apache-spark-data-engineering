from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ventas")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

esquema = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
)
ventas = spark.read.schema(esquema).option("header", True).csv("datos/ventas.csv")
ventas.printSchema()
print("Filas:", ventas.count())
print("Total:", ventas.select(F.sum("importe").alias("total")).collect()[0][0])
