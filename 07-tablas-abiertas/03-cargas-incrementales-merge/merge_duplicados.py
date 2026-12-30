import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("merge-duplicados")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
    ).getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
ESQUEMA = "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
TABLA = str(Path("tablas/pedidos_dup").resolve())
pedidos = spark.read.csv("datos/pedidos.csv", header=True, schema=ESQUEMA,
                         timestampFormat="yyyy-MM-dd HH:mm")
shutil.rmtree("tablas/pedidos_dup", ignore_errors=True)
pedidos.write.format("delta").mode("overwrite").save(TABLA)
tabla = DeltaTable.forPath(spark, TABLA)

duplicado = pedidos.filter(F.col("pedido_id") == 50001)
fuente = pedidos.unionByName(duplicado)
print("Filas de origen:", fuente.count())
try:
    tabla.alias("existente").merge(fuente.alias("nuevo"),
                                   "existente.pedido_id = nuevo.pedido_id").whenMatchedUpdateAll(
        ).whenNotMatchedInsertAll().execute()
except Exception as exc:
    linea = next((x for x in str(exc).splitlines()
                  if "DELTA_MULTIPLE_SOURCE_ROW" in x), str(exc).splitlines()[0])
    print("MERGE con claves repetidas:", type(exc).__name__)
    print(" ", linea.strip()[:130])

ventana = Window.partitionBy("pedido_id").orderBy(F.col("fecha").desc())
dedup = fuente.withColumn("fila", F.row_number().over(ventana)).filter("fila = 1").drop("fila")
print("Filas de origen tras row_number:", dedup.count())
tabla.alias("existente").merge(dedup.alias("nuevo"),
                               "existente.pedido_id = nuevo.pedido_id").whenMatchedUpdateAll(
    ).whenNotMatchedInsertAll().execute()
print("Tras el MERGE con origen deduplicado:",
      spark.read.format("delta").load(TABLA).count(), "pedidos")
spark.stop()
