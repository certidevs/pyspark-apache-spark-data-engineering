from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("last-sin-marco")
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

orden = Window.partitionBy("cliente_id").orderBy("fecha")
todo = orden.rowsBetween(
    Window.unboundedPreceding, Window.unboundedFollowing
)

(
    pedidos.withColumn("sin_marco", F.last("pedido_id").over(orden))
    .withColumn("con_marco", F.last("pedido_id").over(todo))
    .filter("cliente_id = 1")
    .orderBy("fecha")
    .select("pedido_id", "fecha", "sin_marco", "con_marco")
    .show(10, False)
)
spark.stop()
