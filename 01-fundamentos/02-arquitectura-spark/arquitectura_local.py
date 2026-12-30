import sys
import time

from pyspark.sql import SparkSession

hilos = int(sys.argv[1])
spark = (
    SparkSession.builder.appName("brujula-arquitectura")
    .master(f"local[{hilos}]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("ERROR")
numeros = spark.range(8_000_000, numPartitions=8)


def tarea_de_un_segundo(filas):
    time.sleep(1)


sc.setJobDescription("Ocho tareas de un segundo")
tiempos = []
for _ in range(3):
    inicio = time.perf_counter()
    numeros.foreachPartition(tarea_de_un_segundo)
    tiempos.append(time.perf_counter() - inicio)

print(f"Hilos: {sc.defaultParallelism}")
print(f"Particiones: {numeros.rdd.getNumPartitions()}")
print(f"Mejor de 3 repeticiones: {min(tiempos):.1f} s".replace(".", ","))
input(f"Abre {sc.uiWebUrl} y pulsa Intro para terminar ")
spark.stop()
