from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.master("local[1]").appName("dinero").getOrCreate()

decimas = spark.createDataFrame([(0.1,)] * 10, "x double")
print("Suma en double:", repr(decimas.select(F.sum("x")).collect()[0][0]))
print("0.1 + 0.2:", repr(decimas.select(F.lit(0.1) + F.lit(0.2)).collect()[0][0]))

decimales = spark.createDataFrame([(Decimal("0.10"),)] * 10, "x decimal(10,2)")
print("Suma en decimal:", decimales.select(F.sum("x")).collect()[0][0])
