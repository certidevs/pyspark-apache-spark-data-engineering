from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("brujula-sesion")
    .master("local[2]")
    .getOrCreate()
)
existente = SparkSession.builder.appName("otra-aplicacion").getOrCreate()
print("misma sesión:", existente is spark)
print("appName activo:", spark.sparkContext.appName)
spark.stop()
