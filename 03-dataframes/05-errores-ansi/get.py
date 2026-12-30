from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("get").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base = spark.createDataFrame([(1,)], "x int")
lista = F.array(F.lit(10), F.lit(20))
print("get, posición 0:", base.select(F.get(lista, 0)).collect())
primero = base.select(F.try_element_at(lista, F.lit(1))).collect()
print("try_element_at, posición 1:", primero)
con_get = base.select(F.get(lista, 2).alias("valor"))
con_element_at = base.select(F.try_element_at(lista, F.lit(3)).alias("valor"))
print("get, fuera de rango:", con_get.collect())
print("try_element_at, fuera de rango:", con_element_at.collect())
print("Nulos:", con_get.filter(F.col("valor").isNull()).count())
