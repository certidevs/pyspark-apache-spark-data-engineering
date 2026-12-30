import pandas as pd
import pyspark.pandas as ps
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("con-ps").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = ps.read_csv("datos/ventas.csv")
print("Con pyspark.pandas:")
print(ventas.groupby("canal")["importe"].sum())
