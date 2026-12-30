import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("merge-repetir")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
    ).getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
ESQUEMA = "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
TABLA = str(Path("tablas/pedidos_merge").resolve())
pedidos = spark.read.csv("datos/pedidos.csv", header=True, schema=ESQUEMA,
                         timestampFormat="yyyy-MM-dd HH:mm")

shutil.rmtree("tablas/pedidos_merge", ignore_errors=True)
pedidos.write.format("delta").mode("overwrite").save(TABLA)
print("Escritura inicial:", spark.read.format("delta").load(TABLA).count(), "pedidos")
pedidos.write.format("delta").mode("append").save(TABLA)
print("Append de la misma carga:", spark.read.format("delta").load(TABLA).count(), "pedidos")

shutil.rmtree("tablas/pedidos_merge", ignore_errors=True)
pedidos.write.format("delta").mode("overwrite").save(TABLA)
tabla = DeltaTable.forPath(spark, TABLA)
for n in (1, 2):
    tabla.alias("existente").merge(pedidos.alias("nuevo"),
                                   "existente.pedido_id = nuevo.pedido_id").whenMatchedUpdate(
        set={"cliente_id": F.col("nuevo.cliente_id"), "fecha": F.col("nuevo.fecha"),
             "canal": F.col("nuevo.canal"), "estado": F.col("nuevo.estado")},
        condition="existente.cliente_id <> nuevo.cliente_id OR existente.canal <> nuevo.canal "
                  "OR existente.estado <> nuevo.estado OR existente.fecha <> nuevo.fecha",
    ).whenNotMatchedInsertAll().execute()
    print(f"MERGE {n}:", spark.read.format("delta").load(TABLA).count(), "pedidos")
historial = spark.sql(f"DESCRIBE HISTORY delta.`{TABLA}`").select("version", "operation")
historial.show(truncate=False)
metricas = spark.sql(f"DESCRIBE HISTORY delta.`{TABLA}`").filter("version = 2").select(
    "operationMetrics").first()[0]
print("Segundo MERGE: actualizadas =", metricas["numTargetRowsMatchedUpdated"],
      "| insertadas =", metricas["numTargetRowsInserted"])
spark.stop()
