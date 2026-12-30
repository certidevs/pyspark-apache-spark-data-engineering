from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.config("spark.log.level", "ERROR").getOrCreate()

esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = spark.readStream.schema(esquema).json("llegada/pedidos")

recuento = avisos.groupBy("canal").agg(F.count("*").alias("avisos"))

consulta = (
    recuento.writeStream.outputMode("complete")
    .format("console")
    .option("checkpointLocation", "checkpoint/avisos")
    .start()
)
consulta.awaitTermination()
