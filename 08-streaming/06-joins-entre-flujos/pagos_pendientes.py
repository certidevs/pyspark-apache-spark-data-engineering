import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("pagos_pendientes")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

horas = int(sys.argv[1])
esquema_pedidos = (
    "evento_id STRING, pedido_id INT, cliente_id INT, "
    "fecha TIMESTAMP, canal STRING, total DECIMAL(10,2)"
)
esquema_pagos = (
    "pago_id STRING, pedido_id INT, fecha TIMESTAMP, "
    "importe DECIMAL(10,2), metodo STRING"
)
pedidos = (
    spark.readStream.schema(esquema_pedidos)
    .option("maxFilesPerTrigger", 1)
    .json("datos/flujo/pedidos")
    .withWatermark("fecha", "4 hours")
    .dropDuplicatesWithinWatermark(["pedido_id"])
    .select(F.col("pedido_id"), F.col("fecha").alias("fecha_pedido"))
)
pagos = (
    spark.readStream.schema(esquema_pagos)
    .option("maxFilesPerTrigger", 1)
    .json("datos/flujo/pagos")
    .withWatermark("fecha", "4 hours")
    .select(
        F.col("pedido_id").alias("pago_pedido_id"),
        F.col("fecha").alias("fecha_pago"),
    )
)
plazo = F.col("fecha_pedido") + F.expr(f"INTERVAL {horas} HOURS")
condicion = (
    (F.col("pedido_id") == F.col("pago_pedido_id"))
    & (F.col("fecha_pago") >= F.col("fecha_pedido"))
    & (F.col("fecha_pago") <= plazo)
)
cruce = pedidos.join(pagos, condicion, "left_outer")

ruta = "pendientes"
consulta = (
    cruce.filter(F.col("pago_pedido_id").isNull())
    .writeStream.outputMode("append")
    .format("parquet")
    .option("path", ruta)
    .option("checkpointLocation", "checkpoint/pendientes")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

sin_pago = spark.read.parquet(ruta).orderBy("fecha_pedido")
print("Pedidos sin pago:", sin_pago.count())
sin_pago.select("pedido_id", "fecha_pedido").show(truncate=False)
