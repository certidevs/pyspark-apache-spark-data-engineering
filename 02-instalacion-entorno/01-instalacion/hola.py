from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("hola")
    .master("local[2]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version)
spark.range(3).show()
spark.stop()
