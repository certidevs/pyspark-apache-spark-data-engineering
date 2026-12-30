import gzip
from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("comprimir").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
origen = Path("datos/ventas.csv")
destino = Path("datos/ventas.csv.gz")
with origen.open("rb") as entrada, gzip.open(destino, "wb") as salida:
    salida.write(entrada.read())
ventas = spark.read.option("header", True).option("inferSchema", True).csv(str(destino))
print("Filas:", ventas.count())
print("Particiones de este archivo GZip:", ventas.rdd.getNumPartitions())
