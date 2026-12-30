from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = (
    spark.readStream.schema(esquema)
    .option("maxFilesPerTrigger", 1)
    .json("llegada/pedidos")
)

por_fichero = avisos.groupBy(F.col("_metadata.file_name").alias("fichero"))
consulta = (
    por_fichero.agg(F.count("*").alias("avisos"))
    .orderBy("fichero")
    .writeStream.outputMode("complete")
    .format("console")
    .option("checkpointLocation", "checkpoint/fichero")
    .start()
)
consulta.awaitTermination()
