import logging

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("division-cero-brujula")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
logging.getLogger("DataFrameQueryContextLogger").disabled = True

esquema = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema)
descuento = F.col("unidades") * F.col("precio") - F.col("importe")
ratios = ventas.select("producto", (F.col("importe") / descuento).alias("ventas_por_euro"))
print("La columna está definida y no ha fallado nada")

try:
    ratios.show(3)
except Exception as error:
    print(str(error).strip())

ventas.select("producto", F.try_divide("importe", descuento).alias("ventas_por_euro")).show(3)
spark.stop()
