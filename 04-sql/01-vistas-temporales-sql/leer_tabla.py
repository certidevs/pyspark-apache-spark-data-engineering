import os

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("leer-tabla")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("En spark-warehouse:", sorted(os.listdir("spark-warehouse")))
spark.read.parquet("spark-warehouse/pedidos_por_canal").show()
spark.table("pedidos_por_canal").show()
spark.stop()
