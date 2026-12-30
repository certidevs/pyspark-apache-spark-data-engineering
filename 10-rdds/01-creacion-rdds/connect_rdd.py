from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("connect-rdd").remote("local[*]").getOrCreate()
df = spark.read.csv("datos/pedidos.csv", header=True)
print("Filas leídas con Spark Connect:", df.count())
_ = df.rdd
spark.stop()
