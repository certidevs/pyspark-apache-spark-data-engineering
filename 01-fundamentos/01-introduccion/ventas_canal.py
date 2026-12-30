from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("ventas-brujula")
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

totales = ventas.groupBy("canal").agg(F.sum("importe").alias("importe"))
salida = totales.orderBy(F.desc("importe")).select(
    "canal",
    F.translate(F.format_number("importe", 2), ",.", ".,").alias("importe_eur"),
)
salida.show(truncate=False)
spark.stop()
