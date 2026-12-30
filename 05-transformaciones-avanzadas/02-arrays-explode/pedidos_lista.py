from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("pedidos-lista")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema_ped = (
    "pedido_id INT, cliente_id INT, fecha TIMESTAMP, canal STRING, estado STRING"
)
esquema_ven = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)
pedidos = spark.read.csv("datos/pedidos.csv", header=True, schema=esquema_ped)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema_ven)

agrupados = (
    pedidos.select("pedido_id", "estado")
    .join(
        ventas.select("pedido_id", "producto", "unidades", "importe"),
        "pedido_id",
        "left",
    )
    .groupBy("pedido_id", "estado")
    .agg(
        F.sort_array(F.collect_list(
            F.when(
                F.col("producto").isNotNull(),
                F.struct("producto", "unidades", "importe"),
            )
        )).alias("lineas")
    )
)

agrupados.filter(F.col("pedido_id") == 50002).show(truncate=False)
con_explode = agrupados.select("pedido_id", F.explode("lineas").alias("linea"))
con_outer = agrupados.select("pedido_id", F.explode_outer("lineas").alias("linea"))
print("Pedidos en agrupados:     ", agrupados.count())
print("Cancelados lista vacía:   ", agrupados.filter(F.size("lineas") == 0).count())
print("Pedidos con explode:      ", con_explode.select("pedido_id").distinct().count())
print("Pedidos con explode_outer:", con_outer.select("pedido_id").distinct().count())
spark.stop()
