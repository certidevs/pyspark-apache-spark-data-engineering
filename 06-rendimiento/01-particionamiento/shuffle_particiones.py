import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("shuffle-particiones")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.range(3_000_000).withColumn("clave", F.col("id") % 2000)


def agrupar():
    return df.groupBy("clave").agg(F.count("*").alias("filas"))


agrupar().collect()
for numero in (8, 200, 201):
    spark.conf.set("spark.sql.shuffle.partitions", str(numero))
    tiempos = []
    for _ in range(4):
        inicio = time.perf_counter()
        agrupar().collect()
        tiempos.append(time.perf_counter() - inicio)
    leidas = agrupar().select(F.spark_partition_id()).distinct().count()
    print(f"{numero} particiones: {min(tiempos[1:]):.2f} s, leídas: {leidas}")
spark.stop()
