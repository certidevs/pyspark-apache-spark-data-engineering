from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("ventas-mes-df")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

pedidos = spark.read.csv(
    "datos/pedidos.csv", header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, "
    "canal string, estado string",
)
lineas = spark.read.csv(
    "datos/lineas_pedido.csv", header=True,
    schema="linea_id int, pedido_id int, producto_id int, "
    "unidades int, precio decimal(10,2), descuento decimal(4,2)",
)

resultado = (
    pedidos.filter("estado <> 'Cancelado'")
    .join(lineas, "pedido_id")
    .withColumn(
        "importe", F.col("unidades") * F.col("precio") * (1 - F.col("descuento"))
    )
    .groupBy(F.date_format("fecha", "yyyy-MM").alias("mes"))
    .agg(F.sum("importe").cast("decimal(10,2)").alias("importe"))
    .orderBy("mes")
)
resultado.show(30, False)
spark.stop()
