from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.config("spark.log.level", "ERROR").getOrCreate()

esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = spark.read.schema(esquema).json("datos/flujo/pedidos")

recuento = avisos.groupBy("canal").agg(F.count("*").alias("avisos"))
recuento.show()

spark.stop()
