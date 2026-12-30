import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType

spark = SparkSession.builder.appName("quien").master("local[2]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
quien = F.udf(
    lambda valor: sys.executable + " | " + sys.version.split()[0],
    StringType(),
)
spark.range(4).withColumn("interprete", quien("id")).show(truncate=False)
spark.stop()
