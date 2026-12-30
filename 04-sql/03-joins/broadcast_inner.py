from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("broadcast-inner")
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
clientes = spark.read.csv(
    "datos/clientes.csv", header=True,
    schema="cliente_id int, nombre string, ciudad string, "
    "fecha_alta date, captacion string",
)
pedidos.createOrReplaceTempView("pedidos")
clientes.createOrReplaceTempView("clientes")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")

print("=== sin pista ===")
pedidos.join(clientes, "cliente_id").explain()

print("=== pista en SQL ===")
spark.sql(
    "SELECT /*+ BROADCAST(c) */ * FROM pedidos p "
    "JOIN clientes c ON p.cliente_id = c.cliente_id"
).explain()

print("=== F.broadcast ===")
pedidos.join(F.broadcast(clientes), "cliente_id").explain()
spark.stop()
