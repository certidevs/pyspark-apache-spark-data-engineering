from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("manual-brujula")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

limpios = spark.read.parquet("spark-warehouse/pedidos_limpios")
manual = (
    limpios.withColumn("mes", F.date_format("fecha", "yyyy-MM"))
    .groupBy("mes", "canal")
    .agg(F.sum("importe").alias("total_euros"))
)
publicado = spark.read.parquet("spark-warehouse/ventas_mensuales")
solo_pipeline = publicado.exceptAll(manual).count()
solo_manual = manual.exceptAll(publicado).count()
print("Filas manual:", manual.count())
print("Solo en el pipeline:", solo_pipeline)
print("Solo en manual:", solo_manual)
print("Diferencias en ambos sentidos:", solo_pipeline + solo_manual)
spark.stop()
