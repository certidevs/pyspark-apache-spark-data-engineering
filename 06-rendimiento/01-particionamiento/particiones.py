from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("particiones")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.range(3_000_000)
distribucion = (
    df.withColumn("particion", F.spark_partition_id())
    .groupBy("particion")
    .agg(F.count("*").alias("filas"))
)
print(f"Filas: {df.count()}")
print(f"Particiones: {distribucion.select(F.count('*')).first()[0]}")
resumen = distribucion.agg(
    F.min("filas").alias("minimo"),
    F.max("filas").alias("maximo"),
    F.avg("filas").alias("media"),
).first()
print(
    f"Filas por particion: minimo {resumen[0]}, maximo {resumen[1]},"
    f" media {resumen[2]:.0f}"
)
distribucion.orderBy("particion").show(5)
spark.stop()
