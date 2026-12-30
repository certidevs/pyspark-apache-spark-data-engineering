from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("umbral-broadcast")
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

print("=== Umbral -1 ===")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
pedidos.join(clientes, "cliente_id").explain()
print("=== Umbral por defecto ===")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "10MB")
pedidos.join(clientes, "cliente_id").explain()
spark.stop()
