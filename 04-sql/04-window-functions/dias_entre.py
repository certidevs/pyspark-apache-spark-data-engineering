from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("dias-entre")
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
compras = pedidos.filter("estado <> 'Cancelado'")

ventana = Window.partitionBy("cliente_id").orderBy("fecha")
con_lag = (
    compras.withColumn("previa", F.lag("fecha").over(ventana))
    .withColumn("dias", F.datediff("fecha", "previa"))
)
con_lag.filter("cliente_id = 1").orderBy("fecha").select(
    "pedido_id", "fecha", "previa", "dias"
).show(10, False)
spark.stop()
