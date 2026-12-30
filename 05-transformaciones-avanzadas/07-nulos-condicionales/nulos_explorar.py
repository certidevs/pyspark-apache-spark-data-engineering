from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("nulos-explorar")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
exp = exp.withColumn("ciudad_limpia", F.initcap(F.trim("Ciudad")))

print("Total filas:", exp.count())
(
    exp.filter(F.col("ciudad_limpia").isNull())
    .groupBy("canal")
    .count()
    .orderBy(F.desc("count"))
    .show()
)

es_madrid = exp.filter(F.col("ciudad_limpia") == "Madrid").count()
no_madrid = exp.filter(F.col("ciudad_limpia") != "Madrid").count()
nulos = exp.filter(F.col("ciudad_limpia").isNull()).count()
print("Madrid:", es_madrid, "No Madrid:", no_madrid, "Nulos:", nulos)
print("Suma Madrid + No Madrid:", es_madrid + no_madrid)
spark.stop()
