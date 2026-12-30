from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("lateral")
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
pedidos.createOrReplaceTempView("pedidos")
lineas.createOrReplaceTempView("lineas_pedido")

spark.sql(
    """
    SELECT p.pedido_id, t.producto_id, t.precio
    FROM pedidos p
    JOIN LATERAL (
        SELECT producto_id, precio
        FROM lineas_pedido l
        WHERE l.pedido_id = p.pedido_id
        ORDER BY precio DESC, producto_id
        LIMIT 2
    ) t
    ORDER BY p.pedido_id, t.precio DESC, t.producto_id
    LIMIT 6
    """
).show()
spark.stop()
