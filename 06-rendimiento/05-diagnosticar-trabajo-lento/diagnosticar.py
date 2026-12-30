import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

REGISTROS = Path(__file__).resolve().parent / "registros" / "eventos"
caso = sys.argv[1] if len(sys.argv) > 1 else "sesgo"
particiones = {"memoria": 1, "troceado": 2000}.get(caso, 8)

spark = (
    SparkSession.builder.appName(caso)
    .master("local[4]")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", f"file://{REGISTROS}")
    .config("spark.sql.shuffle.partitions", particiones)
    .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Ocho de cada diez facturas son del cliente 0
facturas = spark.range(3_000_000).withColumn(
    "cliente_id",
    F.when(F.col("id") % 5 == 0, F.col("id") % 200).otherwise(F.lit(0)),
)
texto = F.col("id").cast("string")

if caso == "memoria":
    informe = facturas.withColumn("huella", F.sha2(texto, 256)).orderBy("huella")
elif caso == "troceado":
    informe = facturas.groupBy("cliente_id").count()
else:
    clientes = spark.range(200).withColumnRenamed("id", "cliente_id")
    if caso == "arreglado":
        clientes = F.broadcast(clientes)
    firma = F.crc32(F.sha2(F.sha2(F.sha2(texto, 512), 512), 512))
    informe = (
        facturas.join(clientes, "cliente_id")
        .groupBy("cliente_id")
        .agg(F.count("*").alias("facturas"), F.sum(firma).alias("control"))
    )

spark.sparkContext.setJobDescription(f"Informe de facturas ({caso})")
informe.write.format("noop").mode("overwrite").save()
spark.stop()
print(f"Informe {caso} terminado")
