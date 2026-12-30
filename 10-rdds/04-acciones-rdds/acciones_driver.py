import sys
from decimal import Decimal
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("acciones-driver")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
filas = lineas.filter(lambda l: l != cabecera).map(lambda l: l.split(","))
importes = filas.map(lambda p: Decimal(p[9]))
por_canal = filas.map(lambda p: (p[3], Decimal(p[9])))

print("count():     ", filas.count())
print("first():     ", filas.first()[5])
print("take(3):     ", [p[5] for p in filas.take(3)])
print("top(3):      ", importes.top(3))
print("takeOrdered: ", importes.takeOrdered(3))

muestra = importes.take(3)
todos = importes.collect()
print("en driver -> take(3):", len(muestra), "elem,", sys.getsizeof(muestra), "B")
print("en driver -> collect:", len(todos), "elem,", sys.getsizeof(todos), "B")
print("countByKey():", dict(sorted(por_canal.countByKey().items())))
spark.stop()
