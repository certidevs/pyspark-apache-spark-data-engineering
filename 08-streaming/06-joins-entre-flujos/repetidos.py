import sys

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("repetidos")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

horas = int(sys.argv[1])
esquema = (
    "evento_id STRING, pedido_id INT, cliente_id INT, "
    "fecha TIMESTAMP, canal STRING, total DECIMAL(10,2)"
)
avisos = spark.read.schema(esquema).json("datos/flujo/pedidos")
print("Avisos en los ficheros:", avisos.count())

pedidos = (
    spark.readStream.schema(esquema)
    .option("maxFilesPerTrigger", 1)
    .json("datos/flujo/pedidos")
    .withWatermark("fecha", f"{horas} hours")
    .dropDuplicatesWithinWatermark(["pedido_id"])
)

ruta = f"salida/pedidos_{horas}h"
consulta = (
    pedidos.writeStream.outputMode("append")
    .format("parquet")
    .option("path", ruta)
    .option("checkpointLocation", f"checkpoint/pedidos_{horas}h")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

tabla = spark.read.parquet(ruta)
print("Pedidos distintos en la tabla:", tabla.count())
