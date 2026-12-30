import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("delta-esquema")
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
TABLA = str(Path("tablas/esquema").resolve())
shutil.rmtree("tablas/esquema", ignore_errors=True)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=ESQUEMA)
ventas.write.format("delta").mode("overwrite").save(TABLA)
print(f"v inicial: {ventas.count()} filas")

extra = ventas.filter(F.col("pedido_id") == 50001).withColumn("canal_nuevo", F.lit("Web"))
try:
    extra.write.format("delta").mode("append").save(TABLA)
except Exception as exc:
    linea = next((x for x in str(exc).splitlines() if "DELTA_METADATA_MISMATCH" in x),
                 str(exc).splitlines()[0])
    print("Append con columna nueva:", type(exc).__name__)
    print(" ", linea.strip()[:130])

extra.write.format("delta").mode("append").option("mergeSchema", "true").save(TABLA)
tabla = spark.read.format("delta").load(TABLA)
print("Con mergeSchema:", tabla.columns[-1], "| filas:", tabla.count())
spark.stop()
