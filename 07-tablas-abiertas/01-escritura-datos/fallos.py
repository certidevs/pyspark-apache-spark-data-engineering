import os

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("fallos-escritura")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
df = spark.createDataFrame([(1, "ana"), (2, "luis")], "id int, nombre string")

df.write.mode("overwrite").option("header", "true").csv("salida/ventas.csv")
print("salida/ventas.csv es carpeta:", os.path.isdir("salida/ventas.csv"))

df.write.mode("overwrite").parquet("salida/prueba_modos")
print("Primera escritura en salida/prueba_modos: hecha")
df.write.mode("ignore").parquet("salida/prueba_modos")
print("ignore sobre una carpeta que ya existe: no escribe ni falla")
try:
    df.write.mode("errorIfExists").parquet("salida/prueba_modos")
except Exception as exc:
    print("errorIfExists sobre una carpeta que ya existe:")
    print(" ", type(exc).__name__, "-", str(exc).splitlines()[0][:110])

ventas = spark.read.parquet("salida/ventas")
try:
    ventas.write.mode("overwrite").parquet("salida/ventas")
except Exception as exc:
    print("Sobrescribir la carpeta que se está leyendo:")
    linea = next((x for x in str(exc).splitlines() if "FAILED_READ_FILE" in x), "")
    print(" ", type(exc).__name__, "-", (linea.strip()[:110] or "falla al leer ficheros borrados"))
spark.stop()
