import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("merge-scd2")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
    ).getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
ESQUEMA = "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
TABLA = str(Path("tablas/pedidos_historial").resolve())
pedidos = spark.read.csv("datos/pedidos.csv", header=True, schema=ESQUEMA,
                         timestampFormat="yyyy-MM-dd HH:mm")
lote = pedidos.withColumn("desde", F.col("fecha")).withColumn(
    "hasta", F.lit(None).cast("timestamp"))
shutil.rmtree("tablas/pedidos_historial", ignore_errors=True)
lote.write.format("delta").mode("overwrite").save(TABLA)
print("Carga inicial:", spark.read.format("delta").load(TABLA).count(), "filas")

def aplicar_cambios(nuevo_lote):
    actual = spark.read.format("delta").load(TABLA).filter(F.col("hasta").isNull())
    cierre = nuevo_lote.alias("nuevo").join(actual.alias("actual"), "pedido_id") \
        .filter("nuevo.estado <> actual.estado") \
        .select("nuevo.pedido_id", "actual.cliente_id", "actual.fecha", "actual.canal",
                "actual.estado", "actual.desde", F.col("nuevo.desde").alias("hasta"))
    fuente = cierre.unionByName(nuevo_lote)
    DeltaTable.forPath(spark, TABLA).alias("existente").merge(
        fuente.alias("nuevo"),
        "existente.pedido_id = nuevo.pedido_id AND existente.desde = nuevo.desde"
    ).whenMatchedUpdate(set={"hasta": F.col("nuevo.hasta")},
                        condition="nuevo.hasta IS NOT NULL").whenNotMatchedInsertAll().execute()

cambio = lote.filter(F.col("pedido_id").isin(50001, 50002, 50003)).withColumns(
    {"desde": F.col("fecha") + F.expr("INTERVAL 10 DAYS"),
     "estado": F.when(F.col("estado") == "Entregado", "Devuelto").otherwise(F.col("estado"))})
aplicar_cambios(cambio)
print("Tras el cambio:", spark.read.format("delta").load(TABLA).count(), "filas")
print("Pedido 50001:")
spark.read.format("delta").load(TABLA).filter("pedido_id = 50001").orderBy("desde").show(
    truncate=False)
aplicar_cambios(cambio)
print("Repetido:", spark.read.format("delta").load(TABLA).count(), "filas")
spark.stop()
