from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("canal").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
)
ventas = spark.read.schema(esquema).option("header", True).csv("datos/ventas.csv")

resumen = ventas.groupBy("canal").agg(
    F.sum("importe").alias("total"),
    F.sum("unidades").alias("unidades"),
    F.countDistinct("pedido_id").alias("pedidos"),
)
resumen.orderBy("canal").show()
mayor = resumen.orderBy(F.col("total").desc()).first()
print("Canal con mayor importe:", mayor["canal"], f"{mayor['total']:.2f}")

sobre_umbral = resumen.filter(F.col("total") > 200000)
canales = sobre_umbral.select("canal").orderBy("canal").collect()
print("Canales sobre 200000:", [fila.canal for fila in canales])
