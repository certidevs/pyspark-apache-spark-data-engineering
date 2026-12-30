from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("aprox").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

datos = spark.range(3000000).withColumn("clave", F.col("id") % 1000)
print("Exacto:", datos.select(F.countDistinct("clave")).collect()[0][0])
print("Aproximado:", datos.select(F.approx_count_distinct("clave", 0.05)).collect()[0][0])
