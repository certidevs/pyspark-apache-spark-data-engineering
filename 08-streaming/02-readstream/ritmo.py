from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

filas = spark.readStream.format("rate").option("rowsPerSecond", 5).load()
consulta = filas.writeStream.format("noop").start()
consulta.awaitTermination(12)

progreso = consulta.lastProgress
print("Filas del último lote:", progreso["numInputRows"])
print("Filas por segundo:", progreso["inputRowsPerSecond"])
consulta.stop()
