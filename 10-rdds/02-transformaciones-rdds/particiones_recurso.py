import csv
import pandas as pd
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("particiones-recurso")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

def abrir_catalogo():
    with open("datos/productos.csv", newline="", encoding="utf-8") as archivo:
        return {fila["producto"] for fila in csv.DictReader(archivo)}

lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
rdd = lineas.filter(lambda l: l != cabecera)

def validar_particion(iterador):
    productos = abrir_catalogo()
    filas = 0
    coincidencias = 0
    for linea in iterador:
        filas += 1
        producto = next(csv.reader([linea]))[5]
        coincidencias += producto in productos
    yield (1, filas, coincidencias)

res_rdd = rdd.mapPartitions(validar_particion).collect()
print(
    "mapPartitions:", sum(a for a, _, _ in res_rdd), "aperturas,",
    sum(n for _, n, _ in res_rdd), "filas,",
    sum(n for _, _, n in res_rdd), "coinciden",
)

df = spark.read.csv("datos/ventas.csv", header=True).repartition(4)

def contar_lotes(lotes):
    productos = abrir_catalogo()
    filas = 0
    coincidencias = 0
    for lote in lotes:
        filas += len(lote)
        coincidencias += int(lote["producto"].isin(productos).sum())
    yield pd.DataFrame(
        {"aperturas": [1], "filas": [filas], "coinciden": [coincidencias]}
    )

res_df = df.mapInPandas(
    contar_lotes, "aperturas int, filas int, coinciden int"
).collect()
print(
    "mapInPandas:", sum(r["aperturas"] for r in res_df), "aperturas,",
    sum(r["filas"] for r in res_df), "filas,",
    sum(r["coinciden"] for r in res_df), "coinciden",
)
spark.stop()
