import pandas as pd
import pyspark.pandas as ps
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("fallo").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = ps.read_csv("datos/ventas.csv")
try:
    ventas.drop(columns=["ciudad"], inplace=True)
except TypeError as error:
    print("drop con inplace:", type(error).__name__)
    print("Motivo:", str(error).splitlines()[0])
ventas.sort_values("importe", inplace=True)
print("sort_values con inplace: correcto, filas:", ventas.shape[0])
