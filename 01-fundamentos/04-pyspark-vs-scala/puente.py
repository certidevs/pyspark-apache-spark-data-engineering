from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("brujula-puente").master("local[4]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

libras = F.col("kg") * 2.20462
print(libras)
print(type(libras._jc))
spark.stop()
