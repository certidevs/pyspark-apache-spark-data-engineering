from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("union").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

primero = spark.createDataFrame([("Madrid", "Web")], "ciudad string, canal string")
segundo = spark.createDataFrame([("App", "Valencia")], "canal string, ciudad string")

print("union:", primero.union(segundo).collect())
print("unionByName:", primero.unionByName(segundo).collect())
