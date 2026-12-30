from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("vista-temporal-otra")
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
otra = spark.newSession()
otra.sql("SELECT count(*) AS n FROM pedidos").show()
spark.stop()
