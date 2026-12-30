from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("comparar").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

lineas = spark.read.schema(
    "linea_id int, pedido_id int, producto_id int, unidades int,"
    " precio decimal(10,2), descuento decimal(10,2)"
).option("header", True).csv("datos/lineas_pedido.csv")
calculado = lineas.withColumn(
    "importe_calc",
    F.round(
        F.col("unidades") * F.col("precio") * (1 - F.col("descuento")),
        2,
    ),
).withColumn("importe_calc", F.col("importe_calc").cast("decimal(10,2)"))

productos = spark.read.schema(
    "producto_id int, producto string, categoria string,"
    " precio decimal(10,2), coste decimal(10,2)"
).option("header", True).csv("datos/productos.csv")
ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")

unidas = calculado.join(productos, "producto_id").join(ventas, ["pedido_id", "producto"])
print("Filas unidas:", unidas.count())
print("Importes iguales:", unidas.filter(F.col("importe_calc") == F.col("importe")).count())
print("Diferencia máxima:", unidas.select(
    F.max(F.abs(F.col("importe_calc") - F.col("importe")))).collect()[0][0])
