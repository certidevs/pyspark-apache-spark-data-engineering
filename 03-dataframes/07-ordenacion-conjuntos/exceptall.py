from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("exceptall").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

cargados = spark.createDataFrame(
    [("Madrid", "Web"), ("Valencia", "App")], "ciudad string, canal string"
)
recibidos = spark.createDataFrame([("Madrid", "Web")], "ciudad string, canal string")
print("Recibidos y no cargados:", recibidos.exceptAll(cargados).collect())
print("Cargados y no recibidos:", cargados.exceptAll(recibidos).collect())
