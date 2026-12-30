from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("lineas").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "linea_id int, pedido_id int, producto_id int, unidades int,"
    " precio decimal(10,2), descuento decimal(10,2)"
)
lineas = spark.read.schema(esquema).option("header", True).csv("datos/lineas_pedido.csv")

print("Filas:", lineas.count())
lineas.select("pedido_id", "unidades", "precio", "descuento").show(5)
print("Con descuento:", lineas.filter(F.col("descuento") > 0).count())
