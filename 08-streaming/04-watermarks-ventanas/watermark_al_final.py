from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("watermark_al_final")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "evento_id STRING, pedido_id INT, fecha TIMESTAMP, "
    "canal STRING, total DECIMAL(10,2)"
)
avisos = (
    spark.readStream.schema(esquema)
    .option("maxFilesPerTrigger", 1)
    .json("datos/flujo/pedidos")
)

ventas = (
    avisos.groupBy("fecha", "canal")
    .agg(F.count("*").alias("avisos"))
    .withWatermark("fecha", "16 hours")
)

consulta = (
    ventas.writeStream.outputMode("append")
    .format("console")
    .trigger(availableNow=True)
    .option("checkpointLocation", "checkpoint/error")
    .start()
)
consulta.awaitTermination()
