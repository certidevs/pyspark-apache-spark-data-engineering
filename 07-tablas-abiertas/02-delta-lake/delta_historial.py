import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("delta-historial")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
    ).getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
ESQUEMA = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string, "
    "producto string, unidades int, precio decimal(10,2), descuento decimal(4,2), "
    "importe decimal(10,2)"
)
TABLA = str(Path("tablas/historial").resolve())
shutil.rmtree("tablas/historial", ignore_errors=True)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=ESQUEMA)
ventas.write.format("delta").mode("overwrite").save(TABLA)
print(f"Escritas {ventas.count()} filas")
DeltaTable.forPath(spark, TABLA).delete("canal = 'Web'")
print("Tras borrar Web:", spark.read.format("delta").load(TABLA).count(), "filas")
historial = spark.sql(f"DESCRIBE HISTORY delta.`{TABLA}`").select("version", "operation")
historial.show(truncate=False)
print("VERSION AS OF 0:",
      spark.read.format("delta").option("versionAsOf", 0).load(TABLA).count(), "filas")
DeltaTable.forPath(spark, TABLA).restoreToVersion(0)
print("Tras RESTORE a la versión 0:",
      spark.read.format("delta").load(TABLA).count(), "filas")
spark.stop()
