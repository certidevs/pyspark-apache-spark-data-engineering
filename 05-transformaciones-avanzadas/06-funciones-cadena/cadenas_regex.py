from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("cadenas-regex")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
ext = exp.select(
    "Producto",
    F.regexp_extract("Producto", r"(\d+)\s*L", 1).alias("litros"),
)

ext.show(5, truncate=False)
print("No nulos (engana): ", ext.filter(F.col("litros").isNotNull()).count())
print("Vacios '':         ", ext.filter(F.col("litros") == "").count())
print("Con litros reales: ", ext.filter(F.col("litros") != "").count())
spark.stop()
