import io
from contextlib import redirect_stdout

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("plan").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")

buf = io.StringIO()
with redirect_stdout(buf):
    ventas.orderBy("importe").explain()
for linea in buf.getvalue().splitlines():
    if "rangepartitioning" in linea or linea.startswith("+- Sort"):
        print(linea.strip())
