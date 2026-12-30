import time

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("modelo-ejecucion-brujula")
    .master("local[4]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("ERROR")


def trabajos(grupo):
    return len(sc.statusTracker().getJobIdsForGroup(grupo))


# La primera consulta de una sesión tarda más, así que se prepara fuera del cronómetro
spark.range(1).groupBy("id").count()

esquema = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)

sc.setJobGroup("definir", "Definir la consulta")
inicio = time.perf_counter()
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema)
resumen = (
    ventas.filter(F.col("canal") != "Tienda")
    .groupBy("canal")
    .agg(F.sum("importe").alias("total"))
)
ms = (time.perf_counter() - inicio) * 1000
print(f"Definir la consulta: {ms:.0f} ms, {trabajos('definir')} trabajos")

sc.setJobGroup("pedir", "Pedir los totales con collect")
inicio = time.perf_counter()
filas = resumen.collect()
ms = (time.perf_counter() - inicio) * 1000
print(f"Pedir los totales: {ms:.0f} ms, {trabajos('pedir')} trabajo")
for fila in filas:
    print(fila["canal"], fila["total"])

input(f"Abre {sc.uiWebUrl} y pulsa Intro para terminar ")
spark.stop()
