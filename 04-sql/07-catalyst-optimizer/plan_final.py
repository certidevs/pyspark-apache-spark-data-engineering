from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("plan-final")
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

consulta = (
    pedidos.join(lineas, "pedido_id")
    .filter("canal = 'Web'")
    .groupBy("canal")
    .agg(F.sum("unidades").alias("unidades"))
)

print("=== Antes de ejecutar ===")
consulta.explain()
print("Unidades de la web:", consulta.collect()[0]["unidades"])
print("=== Después de ejecutar ===")
consulta.explain()
spark.stop()
