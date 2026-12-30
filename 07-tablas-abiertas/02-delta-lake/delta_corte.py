import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("corte")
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
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=ESQUEMA).withColumns(
    {"anio": F.year("fecha"), "mes": F.month("fecha")}
)
roto = ventas.withColumn("fallo", F.raise_error("corte simulado"))

shutil.rmtree("salida/ventas", ignore_errors=True)
ventas.write.mode("overwrite").partitionBy("anio", "mes").parquet("salida/ventas")
print(f"Parquet escrita: {spark.read.parquet('salida/ventas').count()} filas")
try:
    roto.write.mode("overwrite").partitionBy("anio", "mes").parquet("salida/ventas")
except Exception as exc:
    print("Overwrite de Parquet cortado:", type(exc).__name__)
print(f"Parquet tras el corte: {len(list(Path('salida/ventas').rglob('*.parquet')))} ficheros")

shutil.rmtree("tablas/ventas_delta", ignore_errors=True)
ventas.write.format("delta").mode("overwrite").save("tablas/ventas_delta")
print(f"Delta escrita: {spark.read.format('delta').load('tablas/ventas_delta').count()} filas")
try:
    roto.write.format("delta").mode("overwrite").save("tablas/ventas_delta")
except Exception as exc:
    print("Overwrite de Delta cortado:", type(exc).__name__)
print(f"Delta tras el corte: {spark.read.format('delta').load('tablas/ventas_delta').count()} filas")
spark.stop()
