from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("ultimo-pedido")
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

ventana = Window.partitionBy("cliente_id").orderBy(
    F.desc("fecha"), F.desc("pedido_id")
)
ultimos = (
    pedidos.withColumn("rn", F.row_number().over(ventana))
    .filter(F.col("rn") == 1)
)
ultimos.orderBy("cliente_id").show(8, False)
print("Clientes con algún pedido:", ultimos.count())
spark.stop()
