import contextlib
import io

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("fallo").getOrCreate()
spark.sparkContext.setLogLevel("OFF")

lineas = spark.read.schema(
    "linea_id int, pedido_id int, producto_id int, unidades int,"
    " precio decimal(10,2), descuento decimal(10,2)"
).option("header", True).csv("datos/lineas_pedido.csv")


with contextlib.redirect_stderr(io.StringIO()):
    try:
        lineas.filter((lineas.unidades > 1) and (lineas.precio > 10)).count()
    except Exception as error:
        print("Con and:", error.getErrorClass())
    try:
        lineas.filter((lineas.unidades > 1) & lineas.precio > 10).count()
    except Exception as error:
        print("Sin paréntesis:", error.getErrorClass())

coinciden = lineas.filter(
    (lineas.unidades > 1) & (lineas.precio > 10)
).count()
print("Con & y paréntesis:", coinciden)
