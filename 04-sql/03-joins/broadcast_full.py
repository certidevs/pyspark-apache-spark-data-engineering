from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("broadcast-full")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

pedidos = spark.read.csv(
    "datos/pedidos.csv", header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, "
    "canal string, estado string",
)
clientes = spark.read.csv(
    "datos/clientes.csv", header=True,
    schema="cliente_id int, nombre string, ciudad string, "
    "fecha_alta date, captacion string",
)
pedidos.createOrReplaceTempView("pedidos")
clientes.createOrReplaceTempView("clientes")

spark.sql(
    "SELECT /*+ BROADCAST(c) */ * FROM pedidos p "
    "FULL OUTER JOIN clientes c ON p.cliente_id = c.cliente_id"
).explain()
spark.stop()
