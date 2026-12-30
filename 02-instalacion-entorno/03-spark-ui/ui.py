import os

from pyspark.sql import SparkSession, functions as F

ui_port = os.environ.get("SPARK_UI_PORT", "4040")
spark = (
    SparkSession.builder.appName("brujula-ui")
    .master("local[2]")
    .config("spark.ui.port", ui_port)
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

datos = spark.range(3_000_000, numPartitions=4).withColumn(
    "canal",
    F.when(F.col("id") < 2_970_000, "Web").otherwise("App"),
)
sesgo = datos.repartition(3, "canal")
reparto = (
    sesgo.select(F.spark_partition_id().alias("particion"))
    .groupBy("particion")
    .count()
    .orderBy("particion")
)
print("filas por partición:", [
    (fila["particion"], fila["count"]) for fila in reparto.collect()
])

resumen = datos.groupBy("canal").agg(
    F.count("*").alias("filas"), F.sum("id").alias("total_id")
)
resumen.cache()
print("resultado:", [fila.asDict() for fila in resumen.collect()])
print(f"Spark UI en http://localhost:{ui_port}")
try:
    input("Pulsa Intro para cerrar...")
finally:
    spark.stop()
