from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("brujula-limite-driver")
    .master("local[2]")
    .config("spark.driver.maxResultSize", "10m")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
try:
    spark.range(3_000_000, numPartitions=1).collect()
except Exception as error:
    print(error.java_exception.getMessage().splitlines()[0])
spark.stop()
