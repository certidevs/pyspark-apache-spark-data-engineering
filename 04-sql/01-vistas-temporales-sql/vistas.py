from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("vistas")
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

print("Vistas registradas:", [t.name for t in spark.catalog.listTables()])
print("pedidos existe:", spark.catalog.tableExists("pedidos"))

spark.sql(
    """
    SELECT date_format(fecha, 'yyyy-MM') AS mes,
           CAST(SUM(unidades * precio * (1 - descuento)) AS DECIMAL(10,2))
               AS importe
    FROM pedidos JOIN lineas_pedido USING (pedido_id)
    WHERE estado <> 'Cancelado'
    GROUP BY mes
    ORDER BY mes
    """
).show(30, False)
spark.stop()
