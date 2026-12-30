from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("guardar-tabla")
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
resumen = spark.sql(
    "SELECT canal, count(*) AS n FROM pedidos GROUP BY canal ORDER BY canal"
)
resumen.write.mode("overwrite").saveAsTable("pedidos_por_canal")
print("Tablas:", [(t.name, t.tableType) for t in spark.catalog.listTables()])
spark.table("pedidos_por_canal").show()
spark.stop()
