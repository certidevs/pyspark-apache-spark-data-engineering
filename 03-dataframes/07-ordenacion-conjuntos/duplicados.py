from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("duplicados").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

filas = [(50001, "App", 1), (50001, "Web", 2), (50001, "Tienda", 3)]
df = spark.createDataFrame(filas, "pedido_id int, canal string, prioridad int")
print("dropDuplicates:", df.dropDuplicates(["pedido_id"]).collect())

ventana = Window.partitionBy("pedido_id").orderBy(F.col("prioridad").desc())
elegida = df.withColumn("fila", F.row_number().over(ventana))
elegida = elegida.filter(F.col("fila") == 1).select("pedido_id", "canal")
print("Con criterio:", elegida.collect())
