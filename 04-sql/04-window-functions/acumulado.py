from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("acumulado")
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
diario = ventas.groupBy("fecha", "canal").agg(
    F.sum("importe").cast("decimal(10,2)").alias("importe")
)

orden = Window.partitionBy("canal").orderBy("fecha")
desde_el_principio = orden.rowsBetween(
    Window.unboundedPreceding, Window.currentRow
)
tres_filas = orden.rowsBetween(-2, Window.currentRow)

(
    diario.withColumn("acumulado", F.sum("importe").over(desde_el_principio))
    .withColumn(
        "media_3", F.avg("importe").over(tres_filas).cast("decimal(10,2)")
    )
    .filter("canal = 'Web'")
    .orderBy("fecha")
    .show(5)
)
spark.stop()
