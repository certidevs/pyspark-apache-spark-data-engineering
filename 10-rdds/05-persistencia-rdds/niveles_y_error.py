from pyspark import StorageLevel
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("niveles-y-error")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
rdd = sc.textFile("datos/ventas.csv", minPartitions=4).cache()
df = spark.read.csv("datos/ventas.csv", header=True).cache()
print("RDD.cache():      ", rdd.getStorageLevel())
print("DataFrame.cache():", df.storageLevel)
rdd.unpersist()
df.unpersist()

for nombre in ("MEMORY_ONLY" + "_SER", "MEMORY_AND_DISK" + "_SER"):
    print(f"{nombre} existe:", hasattr(StorageLevel, nombre))
print("Constantes:", [x for x in dir(StorageLevel) if x.isupper()])

otro = sc.parallelize(range(100), 4).persist(StorageLevel.MEMORY_ONLY)
try:
    otro.persist(StorageLevel.DISK_ONLY)
except Exception as error:
    causa = str(error).splitlines()[0]
    print("Cambiar nivel sin unpersist:", type(error).__name__)
    print("Mensaje:", causa)

otro.unpersist()
otro.persist(StorageLevel.DISK_ONLY)
print("Tras unpersist:", otro.getStorageLevel())
otro.unpersist()
spark.stop()
