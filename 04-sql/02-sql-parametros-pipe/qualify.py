from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("qualify")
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
pedidos.createOrReplaceTempView("pedidos")

ultimos = spark.sql(
    """
    SELECT cliente_id, pedido_id, fecha, canal FROM pedidos
    QUALIFY row_number() OVER (
        PARTITION BY cliente_id ORDER BY fecha DESC, pedido_id DESC
    ) = 1
    ORDER BY cliente_id
    """
)
ultimos.show(10, False)
print("Clientes con algún pedido:", ultimos.count())
spark.stop()
