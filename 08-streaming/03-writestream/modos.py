import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

modo = sys.argv[1]
esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = (
    spark.readStream.schema(esquema)
    .option("maxFilesPerTrigger", 1)
    .json("llegada/pedidos")
)

por_canal = avisos.groupBy("canal").agg(F.count("*").alias("avisos"))
consulta = (
    por_canal.writeStream.outputMode(modo)
    .format("console")
    .trigger(availableNow=True)
    .option("checkpointLocation", f"checkpoint/canal_{modo}")
    .start()
)
consulta.awaitTermination()
