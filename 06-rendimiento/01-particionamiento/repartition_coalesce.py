import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("repartition-coalesce")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.range(3_000_000, numPartitions=200)
print("Plan de repartition(8):")
df.repartition(8).explain()
print("Plan de coalesce(8):")
df.coalesce(8).explain()

huella = F.col("id").cast("string")
for _ in range(3):
    huella = F.sha2(huella, 512)
caro = spark.range(3_000_000).select(F.substring(huella, 1, 2).alias("prefijo"))


def cronometrar(datos):
    inicio = time.perf_counter()
    datos.write.format("noop").mode("overwrite").save()
    return time.perf_counter() - inicio


cronometrar(caro)  # primera ejecución para calentar
print(f"Con coalesce(1): {cronometrar(caro.coalesce(1)):.2f} s")
print(f"Con repartition(1): {cronometrar(caro.repartition(1)):.2f} s")
spark.stop()
