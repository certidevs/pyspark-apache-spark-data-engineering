import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("estado")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

lote = sys.argv[1]
for variable in ["pedido", "pago"]:
    estado = (
        spark.read.format("statestore")
        .option("stateVarName", variable)
        .option("batchId", lote)
        .load("checkpoint/avisos")
    )
    print(f"Lote {lote}, filas de {variable}:", estado.count())
    estado.select(
        F.col("key.pedido_id"),
        F.timestamp_millis("value.ms").alias("hora_guardada"),
    ).show(50, truncate=False)
