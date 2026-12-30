from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("conteo").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

exportacion = spark.read.option("header", True).option("sep", ";").csv(
    "datos/exportacion_pedidos.csv"
)
print("Filas:", exportacion.count())
print("Con ciudad:", exportacion.agg(F.count("Ciudad")).collect()[0][0])
print("count(*):", exportacion.agg(F.count("*")).collect()[0][0])
