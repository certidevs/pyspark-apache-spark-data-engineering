from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("reduce-fold-stats")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
nums_2 = sc.parallelize([1, 2, 3, 4, 5], numSlices=2)
nums_4 = sc.parallelize([1, 2, 3, 4, 5], numSlices=4)
print("reduce():         ", nums_2.reduce(lambda a, b: a + b))
print("fold(100) 2 part: ", nums_2.fold(100, lambda a, b: a + b))
print("fold(100) 4 part: ", nums_4.fold(100, lambda a, b: a + b))
print("fold(0)   4 part: ", nums_4.fold(0, lambda a, b: a + b))

lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
importes = lineas.filter(lambda l: l != cabecera).map(lambda l: float(l.split(",")[9]))
print("RDD stats():", importes.stats())

df = spark.read.csv("datos/ventas.csv", header=True)
df = df.withColumn("importe", F.col("importe").cast("decimal(10,2)"))
resumen = df.select("importe").describe()
print("Tipo de describe:", resumen.schema["importe"].dataType.simpleString())
resumen.show()
spark.stop()
