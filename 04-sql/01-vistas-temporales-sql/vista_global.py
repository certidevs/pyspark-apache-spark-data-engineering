from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("vista-global")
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
pedidos.createGlobalTempView("pedidos_global")


def nombres(sesion, *espacio):
    return [t.name for t in sesion.catalog.listTables(*espacio)]


print("Primera sesion:", nombres(spark))
print("Primera sesion, global_temp:", nombres(spark, "global_temp"))

otra = spark.newSession()
print("Sesion nueva:", nombres(otra))
print("Sesion nueva, global_temp:", nombres(otra, "global_temp"))
otra.sql("SELECT count(*) AS n FROM global_temp.pedidos_global").show()
spark.stop()
