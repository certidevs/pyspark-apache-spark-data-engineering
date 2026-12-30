from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("importe").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "linea_id int, pedido_id int, producto_id int, unidades int,"
    " precio decimal(10,2), descuento decimal(10,2)"
)
lineas = spark.read.schema(esquema).option("header", True).csv("datos/lineas_pedido.csv")

calculado = lineas.withColumn(
    "importe_calc",
    F.round(
        F.col("unidades") * F.col("precio") * (1 - F.col("descuento")),
        2,
    ),
)
calculado = calculado.withColumn(
    "importe_calc", F.col("importe_calc").cast("decimal(10,2)")
)
calculado.select("linea_id", "pedido_id", "importe_calc").show(5)
print("Total calculado:", calculado.select(F.sum("importe_calc")).collect()[0][0])
