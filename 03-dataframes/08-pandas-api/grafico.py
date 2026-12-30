import pandas as pd
import pyspark.pandas as ps
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("grafico").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = ps.read_csv("datos/ventas.csv")
figura = ventas.groupby("canal")["importe"].sum().plot(kind="bar")
print("Tipo de figura:", type(figura).__module__ + "." + type(figura).__name__)
