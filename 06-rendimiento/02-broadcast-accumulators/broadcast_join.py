import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from planes import lineas_del_join

spark = (
    SparkSession.builder.appName("broadcast-join")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "producto_id INT, producto STRING, categoria STRING, "
    "precio DECIMAL(10,2), coste DECIMAL(10,2)"
)
catalogo = spark.read.csv("datos/productos.csv", header=True, schema=esquema)
catalogo = catalogo.select("producto_id", "producto")
ventas = spark.range(3_000_000).withColumn("producto_id", F.col("id") % 36 + 101)


def medir(etiqueta, cruce):
    lineas_del_join(cruce)
    tiempos = []
    for _ in range(4):
        inicio = time.perf_counter()
        cruce.count()
        tiempos.append(time.perf_counter() - inicio)
    # La primera ejecución calienta y no cuenta
    print(f"{etiqueta}: {min(tiempos[1:]):.2f} s")


medir("Sin broadcast", ventas.join(catalogo, "producto_id"))
medir("Con F.broadcast", ventas.join(F.broadcast(catalogo), "producto_id"))
spark.stop()
