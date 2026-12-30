import json
import os
import random
import time
import urllib.request
from urllib.parse import urlparse
from pyspark import StorageLevel
from pyspark.sql import SparkSession

puerto = os.environ.get("SPARK_UI_PORT", "4040")
spark = (
    SparkSession.builder.appName("poca-memoria")
    .master("local[4]")
    .config("spark.driver.memory", "512m")
    .config("spark.memory.fraction", "0.05")
    .config("spark.memory.storageFraction", "0.5")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.ui.port", puerto)
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
api = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/storage/rdd"

def medir(nivel, liberar=True):
    cuenta = sc.accumulator(0)

    def generar(i):
        cuenta.add(1)
        return random.Random(i).randbytes(25_000)

    rdd = sc.parallelize(range(800), 8).map(generar).persist(nivel)
    rdd.count()
    despues_1 = cuenta.value
    info = json.loads(urllib.request.urlopen(api).read().decode())
    estado = [
        (x["numCachedPartitions"], x["numPartitions"], x["memoryUsed"], x["diskUsed"])
        for x in info
    ]
    rdd.count()
    despues_2 = cuenta.value
    if liberar:
        rdd.unpersist(blocking=True)
    return despues_1, despues_2, estado

print("MEMORY_ONLY:    ", medir(StorageLevel.MEMORY_ONLY))
print("MEMORY_AND_DISK:", medir(StorageLevel.MEMORY_AND_DISK, liberar=False))
puerto_real = urlparse(sc.uiWebUrl).port
print(f"Spark UI en http://localhost:{puerto_real}", flush=True)
if os.environ.get("ESPERAR_UI"):
    time.sleep(int(os.environ["ESPERAR_UI"]))
spark.stop()
