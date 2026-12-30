from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("arrays-funciones")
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
pedidos = (
    ventas.filter(F.col("pedido_id").isin(50001, 50002))
    .groupBy("pedido_id")
    .agg(
        F.sort_array(F.collect_list(F.struct("producto", "importe"))).alias("lineas"),
    )
    .withColumn("productos", F.transform("lineas", lambda x: x["producto"]))
)

resumen = pedidos.select(
    "pedido_id",
    F.size("lineas").alias("num"),
    F.exists("lineas", lambda x: x["importe"] > 100).alias("hay_caro"),
    F.size(F.filter("lineas", lambda x: x["importe"] >= 50)).alias("de_50_o_mas"),
    F.aggregate(
        "lineas",
        F.lit(0).cast("decimal(10,2)"),
        lambda acc, x: (acc + x["importe"]).cast("decimal(10,2)"),
    ).alias("total_lista"),
)
resumen.orderBy("pedido_id").show()

pedidos.filter(F.col("pedido_id") == 50002).select(
    F.transform("productos", lambda x: F.upper(x)).alias("mayus")
).show(truncate=False)

pedidos.filter(F.col("pedido_id") == 50001).select(
    "pedido_id",
    F.posexplode("productos").alias("pos", "producto"),
).show(truncate=False)
spark.stop()
