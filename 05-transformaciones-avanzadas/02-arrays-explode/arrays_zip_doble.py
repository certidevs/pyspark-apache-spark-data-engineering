from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("arrays-zip-doble")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema_ven = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema_ven)
pedido = (
    ventas.filter(F.col("pedido_id") == 50002)
    .groupBy("pedido_id")
    .agg(
        F.sort_array(F.collect_list(F.struct("producto", "importe"))).alias("lineas"),
    )
    .withColumn("productos", F.transform("lineas", lambda x: x["producto"]))
    .withColumn("importes", F.transform("lineas", lambda x: x["importe"]))
)

doble = pedido.select(
    "pedido_id",
    F.explode("productos").alias("producto"),
    F.explode("importes").alias("importe"),
)
print("Doble explode filas:", doble.count())
print("Doble explode total:", doble.agg(F.sum("importe")).first()[0])

zipped = pedido.select(
    "pedido_id",
    F.explode(F.arrays_zip("productos", "importes")).alias("par"),
).select(
    "pedido_id",
    F.col("par.productos").alias("producto"),
    F.col("par.importes").alias("importe"),
)
zipped.show(truncate=False)
print("arrays_zip filas:", zipped.count())
print("arrays_zip total:", zipped.agg(F.sum("importe")).first()[0])
spark.stop()
