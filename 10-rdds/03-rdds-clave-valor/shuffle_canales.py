import json
import os
import time
import urllib.request
from decimal import Decimal
from urllib.parse import urlparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

puerto = os.environ.get("SPARK_UI_PORT", "4040")
spark = (
    SparkSession.builder.appName("shuffle-canales")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.ui.port", puerto)
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
pares = (
    lineas.filter(lambda l: l != cabecera)
    .map(lambda l: l.split(","))
    .map(lambda p: (p[3], Decimal(p[9])))
)

tot_rbk = sorted(pares.reduceByKey(lambda a, b: a + b).collect())
tot_gbk = sorted(pares.groupByKey().mapValues(lambda vs: sum(vs, Decimal("0"))).collect())

df = spark.read.csv("datos/ventas.csv", header=True)
df = df.withColumn("importe", F.col("importe").cast("decimal(10,2)"))
tot_df = [
    (r["canal"], r["total"])
    for r in df.groupBy("canal")
    .agg(F.sum("importe").alias("total"))
    .orderBy("canal")
    .collect()
]
def formatear_totales(valores):
    return ", ".join(f"{canal}={total}" for canal, total in valores)

print("reduceByKey:", formatear_totales(tot_rbk))
print("groupByKey: ", formatear_totales(tot_gbk))
print("DataFrame:  ", formatear_totales(tot_df))

url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
stages = json.loads(urllib.request.urlopen(url).read().decode())
for s in sorted(stages, key=lambda x: x["stageId"]):
    if s["shuffleWriteBytes"] > 0:
        nombre = s["name"].split(" at ")[0]
        print(f"stage {s['stageId']:2d} {nombre:12s} {s['shuffleWriteBytes']:6d} B")

puerto_real = urlparse(sc.uiWebUrl).port
print(f"Spark UI en http://localhost:{puerto_real}", flush=True)
if os.environ.get("ESPERAR_UI"):
    time.sleep(int(os.environ["ESPERAR_UI"]))
spark.stop()
