from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from procesador import AvisoSinPago

spark = (
    SparkSession.builder.appName("avisos")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config(
        "spark.sql.streaming.stateStore.providerClass",
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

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
    .select("pedido_id", F.lit("pedido").alias("tipo"), "fecha")
)
pagos = (
    spark.readStream.schema(esquema_pagos)
    .option("maxFilesPerTrigger", 1)
    .json("datos/flujo/pagos")
    .select("pedido_id", F.lit("pago").alias("tipo"), "fecha")
    .withWatermark("fecha", "4 hours")
)
eventos = pedidos.unionByName(pagos).withColumn("ms", F.unix_millis("fecha"))

avisos = eventos.groupBy("pedido_id").transformWithState(
    statefulProcessor=AvisoSinPago(),
    outputStructType="pedido_id INT, pedido_ms LONG",
    outputMode="Append",
    timeMode="EventTime",
)

consulta = (
    avisos.withColumn("fecha_pedido", F.timestamp_millis("pedido_ms"))
    .drop("pedido_ms")
    .writeStream.outputMode("append")
    .format("parquet")
    .option("path", "salida/avisos")
    .option("checkpointLocation", "checkpoint/avisos")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

tabla = spark.read.parquet("salida/avisos")
print("Pedidos sin pago:", tabla.count())
tabla.orderBy("pedido_id").show(truncate=False)
