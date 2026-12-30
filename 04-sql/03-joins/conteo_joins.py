from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("conteo-joins")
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
clientes = spark.read.csv(
    "datos/clientes.csv", header=True,
    schema="cliente_id int, nombre string, ciudad string, "
    "fecha_alta date, captacion string",
)

union = pedidos.join(lineas, "pedido_id")
print("pedidos:", pedidos.count())
print("lineas:", lineas.count())
print("clientes:", clientes.count())
print("pedidos + clientes:", pedidos.join(clientes, "cliente_id").count())
print("pedidos + lineas:", union.count())

union.groupBy("canal").agg(
    F.count("*").alias("filas"),
    F.countDistinct("pedido_id").alias("pedidos"),
).orderBy("canal").show()
spark.stop()
