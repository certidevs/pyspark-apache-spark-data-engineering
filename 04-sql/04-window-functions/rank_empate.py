from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("rank-empate")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    "datos/ventas.csv", header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, "
    "categoria string, producto string, unidades int, "
    "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)

ventana = Window.orderBy(F.desc("unidades"))
por_producto = ventas.groupBy("producto").agg(
    F.sum("unidades").alias("unidades")
)
(
    por_producto.withColumn("ranking", F.rank().over(ventana))
    .withColumn("ranking_denso", F.dense_rank().over(ventana))
    .filter("ranking BETWEEN 25 AND 30")
    .orderBy("ranking", "producto")
    .show(truncate=False)
)
spark.stop()
