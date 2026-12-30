from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("ventas-por-canal")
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
    WITH por_linea AS (
        SELECT date_format(fecha, 'yyyy-MM') AS mes, canal,
               unidades * precio * (1 - descuento) AS importe
        FROM pedidos JOIN lineas_pedido USING (pedido_id)
        WHERE estado <> 'Cancelado'
    )
    SELECT * FROM por_linea
    PIVOT (
        CAST(SUM(importe) AS DECIMAL(10,2))
        FOR canal IN ('Web' AS web, 'App' AS app, 'Tienda' AS tienda)
    )
    ORDER BY mes
    """
).show(30, False)
spark.stop()
