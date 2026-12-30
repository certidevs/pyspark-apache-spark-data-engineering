import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("ventas_hora")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

horas = int(sys.argv[1])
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
    avisos.withWatermark("fecha", f"{horas} hours")
    .groupBy(F.window("fecha", "1 hour"), "canal")
    .agg(F.count("*").alias("avisos"), F.sum("total").alias("ventas"))
    .select(F.col("window.start").alias("inicio"), "canal", "avisos", "ventas")
)

ruta = f"salida/ventas_{horas}h"
consulta = (
    ventas.writeStream.outputMode("append")
    .format("parquet")
    .option("path", ruta)
    .option("checkpointLocation", f"checkpoint/ventas_{horas}h")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

for progreso in consulta.recentProgress:
    if progreso["stateOperators"]:
        descartadas = progreso["stateOperators"][0]["numRowsDroppedByWatermark"]
        if descartadas:
            fichero = progreso["batchId"] + 1  # un fichero por lote
            print(
                f"Fichero {fichero:02d}: entran {progreso['numInputRows']} filas,"
                f" se descartan {descartadas}"
            )

tabla = spark.read.parquet(ruta).orderBy("inicio", "canal")
print("Avisos en la tabla:", tabla.agg(F.sum("avisos")).first()[0])
tabla.filter(F.col("canal") == "Tienda").show(truncate=False)
