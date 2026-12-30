import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("por_canal")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
esquema = (
    "evento_id STRING, pedido_id INT, cliente_id INT, "
    "fecha TIMESTAMP, canal STRING, total DECIMAL(10,2)"
)

clave = sys.argv[1]
spark.conf.set("spark.sql.shuffle.partitions", sys.argv[2])
pedidos = spark.readStream.schema(esquema).json("entrada")
if len(sys.argv) > 3:
    pedidos = pedidos.filter(F.col("total") >= F.lit(sys.argv[3]).cast("decimal(10,2)"))
resumen = pedidos.groupBy(clave).agg(
    F.count("*").alias("pedidos"),
    F.sum("total").alias("importe"),
)
consulta = (
    resumen.writeStream.outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "checkpoint/por_canal")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()
progreso = consulta.lastProgress
if progreso:
    particiones = progreso["stateOperators"][0]["numShufflePartitions"]
    print("Particiones de shuffle del estado:", particiones)
else:
    print("Sin ficheros nuevos: no hay lote")
