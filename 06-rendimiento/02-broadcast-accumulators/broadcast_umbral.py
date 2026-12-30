from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from planes import lineas_del_join

spark = (
    SparkSession.builder.appName("broadcast-umbral")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print(f"Umbral: {spark.conf.get('spark.sql.autoBroadcastJoinThreshold')}")
ventas = spark.range(3_000_000).withColumn("producto_id", F.col("id") % 36 + 101)
referencia = spark.range(1_000_000).select(
    (F.col("id") % 36 + 101).alias("producto_id"),
    F.concat(F.lit("lote-"), F.col("id")).alias("lote"),
)
print("Sin hint:")
lineas_del_join(ventas.join(referencia, "producto_id"))
print("Con F.broadcast:")
lineas_del_join(ventas.join(F.broadcast(referencia), "producto_id"))
spark.stop()
