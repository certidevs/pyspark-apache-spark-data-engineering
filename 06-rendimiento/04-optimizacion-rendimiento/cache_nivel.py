from pyspark.sql import SparkSession
from pyspark.storagelevel import StorageLevel

spark = (
    SparkSession.builder.appName("cache-nivel")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("tablas/ventas_3m").select("canal", "importe")
df.persist(StorageLevel.MEMORY_ONLY)
print("Primer persist: ", df.storageLevel)
df.persist(StorageLevel.DISK_ONLY)
print("Segundo persist:", df.storageLevel)
df.unpersist()
df.persist(StorageLevel.DISK_ONLY)
print("Tras unpersist: ", df.storageLevel)
spark.stop()
