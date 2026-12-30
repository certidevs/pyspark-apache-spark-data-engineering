from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("ventas-parquet")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ESQUEMA = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string, "
    "producto string, unidades int, precio decimal(10,2), descuento decimal(4,2), "
    "importe decimal(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=ESQUEMA)
ventas = ventas.withColumns({"anio": F.year("fecha"), "mes": F.month("fecha")})
ventas.write.mode("overwrite").partitionBy("anio", "mes").parquet("salida/ventas")
print(f"Escritas {ventas.count()} filas en salida/ventas")
print("Carpetas de partición:")
for carpeta in sorted(Path("salida/ventas").glob("anio=*")):
    print(" ", carpeta, "->", len(list(carpeta.glob("mes=*"))), "meses")
mes = spark.read.parquet("salida/ventas/anio=2024/mes=1")
print(f"Enero de 2024: {mes.count()} filas, {mes.agg(F.sum('importe')).first()[0]} euros")
spark.stop()
