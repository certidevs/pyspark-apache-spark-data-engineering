from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("group-by-all")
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

spark.sql(
    "SELECT canal, estado, count(*) AS n FROM pedidos"
    " GROUP BY ALL ORDER BY canal, estado"
).show()
spark.stop()
