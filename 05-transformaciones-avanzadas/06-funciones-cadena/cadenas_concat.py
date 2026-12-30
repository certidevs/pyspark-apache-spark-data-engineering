from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("cadenas-concat")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
muestra = exp.filter(F.col("Ciudad").isNull()).limit(1).union(
    exp.filter(F.col("Ciudad").isNotNull()).limit(2)
)

muestra.select(
    "Ciudad",
    "Producto",
    F.concat(F.col("Ciudad"), F.lit(" - "), F.col("Producto")).alias("con_concat"),
    F.concat_ws(" - ", "Ciudad", "Producto").alias("con_concat_ws"),
).show(truncate=False)

correo = spark.createDataFrame([(1, "ana@brujula.example")], ["id", "email"])
correo.select(
    F.replace("email", F.lit(".example"), F.lit(".invalid")).alias("reemplazado"),
    F.substring("email", 1, 3).alias("prefijo"),
).show()
spark.stop()
