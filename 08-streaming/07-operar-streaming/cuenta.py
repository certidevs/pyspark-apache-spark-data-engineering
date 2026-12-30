from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
tabla = spark.read.parquet("tabla")
print("Filas en la tabla:", tabla.count())
print("Pedidos distintos:", tabla.select("pedido_id").distinct().count())
