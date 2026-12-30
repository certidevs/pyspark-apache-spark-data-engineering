from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[1]").appName("desbordamiento").getOrCreate()
spark.sparkContext.setLogLevel("OFF")

df = spark.createDataFrame([(3000000000.0,)], "x double")
try:
    df.select(F.col("x").cast("int")).collect()
except Exception as error:
    print(type(error).__name__)
    print(f"{error.getErrorClass()}: valor 3000000000.0, destino int")
finally:
    spark.stop()
