from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("consultar-brujula")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("Exportación leída:", spark.read.parquet("spark-warehouse/exportacion").count())
exportacion = spark.read.parquet("spark-warehouse/exportacion")
print("Líneas distintas:", exportacion.dropDuplicates().count())
print("Pedidos limpios:", spark.read.parquet("spark-warehouse/pedidos_limpios").count())
mensuales = spark.read.parquet("spark-warehouse/ventas_mensuales")
print("Ventas mensuales:", mensuales.count())
print("Total de las ventas:", mensuales.agg(F.sum("total_euros")).first()[0])
mensuales.orderBy("mes", "canal").limit(6).show(truncate=False)
spark.stop()
