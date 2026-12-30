from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("partitionby")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema)
con_particiones = ventas.withColumns(
    {"anio": F.year("fecha"), "mes": F.month("fecha")}
).select("pedido_id", "fecha", "canal", "importe", "anio", "mes")

con_particiones.write.mode("overwrite").partitionBy("anio", "mes").parquet(
    "tablas/ventas_por_mes"
)

enero_2025 = spark.read.parquet("tablas/ventas_por_mes").filter(
    (F.col("anio") == 2025) & (F.col("mes") == 1)
)
print(f"Enero de 2025: {enero_2025.count()} lineas")
enero_2025.explain("formatted")
spark.stop()
