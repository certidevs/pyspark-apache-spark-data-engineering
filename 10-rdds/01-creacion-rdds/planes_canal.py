from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("planes-canal")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

print("=== Plan del DataFrame ===")
spark.read.csv("datos/pedidos.csv", header=True).groupBy("canal").count().explain()

lineas = sc.textFile("datos/pedidos.csv", minPartitions=4)
cabecera = lineas.first()
por_canal = (
    lineas.filter(lambda linea: linea != cabecera)
    .map(lambda linea: (linea.split(",")[3], 1))
    .reduceByKey(lambda a, b: a + b)
)
print("=== Linaje del RDD ===")
print(por_canal.toDebugString().decode("utf-8"))
spark.stop()
