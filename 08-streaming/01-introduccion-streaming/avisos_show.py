from pyspark.sql import SparkSession

spark = SparkSession.builder.config("spark.log.level", "ERROR").getOrCreate()

esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = spark.readStream.schema(esquema).json("llegada/pedidos")
avisos.show()
