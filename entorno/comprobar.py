"""Comprueba que el entorno funciona: Java, Spark, los datos y una tabla Delta.

    uv run comprobar.py
"""
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

AQUI = Path(__file__).resolve().parent
TABLA = str(AQUI / "tablas/comprobacion")

# Spark usa el Java de JAVA_HOME y, si esa variable no está, el del PATH
java = shutil.which("java", path=os.path.join(os.environ["JAVA_HOME"], "bin") if os.environ.get("JAVA_HOME") else None)
if not java:
    sys.exit("No encuentro Java. Instala Java 21 y abre otra terminal: README.md dice cómo.")
java = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()
print("Java:  ", next((x for x in java if "version" in x), "?"))
print("Python:", sys.version.split()[0])
print("Spark: ", pyspark.__version__)

spark = configure_spark_with_delta_pip(
    SparkSession.builder.appName("comprobar")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.ui.showConsoleProgress", "false")
).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    str(AQUI / "datos/ventas.csv"),
    header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, categoria string, producto string, "
    "unidades int, precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)
por_canal = ventas.groupBy("canal").agg(F.sum("importe").alias("importe")).orderBy(F.desc("importe"))
print(f"\n{ventas.count()} líneas de venta")
por_canal.show()

por_canal.write.format("delta").mode("overwrite").save(TABLA)
version = spark.sql(f"DESCRIBE HISTORY delta.`{TABLA}`").agg(F.max("version")).first()[0]
print(f"Tabla Delta escrita en tablas/comprobacion, versión {version}")
print("Todo funciona.")
spark.stop()
