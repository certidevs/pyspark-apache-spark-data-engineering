import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("sin_hora")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

tipo = "left_outer" if sys.argv[1] == "externo" else "inner"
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
condicion = F.col("pedido_id") == F.col("pago_pedido_id")
cruce = pedidos.join(pagos, condicion, tipo)

consulta = (
    cruce.writeStream.outputMode("append")
    .format("parquet")
    .option("path", "salida/sin_hora")
    .option("checkpointLocation", "checkpoint/sin_hora")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

for progreso in consulta.recentProgress:
    for operador in progreso["stateOperators"]:
        if operador["operatorName"] == "symmetricHashJoin":
            filas = operador["numRowsTotal"]
            print(f"Lote {progreso['batchId'] + 1}: {filas} filas en el join")
