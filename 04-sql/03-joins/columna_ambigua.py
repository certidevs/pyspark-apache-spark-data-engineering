from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("columna-ambigua")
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

por_nombre = pedidos.join(clientes, "cliente_id")
print("Columnas por nombre:", por_nombre.columns)

por_condicion = pedidos.join(clientes, pedidos.cliente_id == clientes.cliente_id)
print("Columnas por condición:", por_condicion.columns)
por_condicion.select("cliente_id")
spark.stop()
