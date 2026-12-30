import time
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("comparar-canal")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

def contar_con_rdd():
    lineas = sc.textFile("datos/pedidos.csv")
    cabecera = lineas.first()
    return (
        lineas.filter(lambda linea: linea != cabecera)
        .map(lambda linea: (linea.split(",")[3], 1))
        .reduceByKey(lambda a, b: a + b)
        .sortByKey()
        .collect()
    )

def contar_con_df():
    df = spark.read.csv("datos/pedidos.csv", header=True)
    return df.groupBy("canal").count().orderBy("canal").collect()

tiempos_rdd, tiempos_df = [], []
for _ in range(5):
    t0 = time.perf_counter()
    res_rdd = contar_con_rdd()
    tiempos_rdd.append(time.perf_counter() - t0)
    t0 = time.perf_counter()
    res_df = contar_con_df()
    tiempos_df.append(time.perf_counter() - t0)

def formatear_conteos(filas):
    return ", ".join(f"{canal}={cantidad}" for canal, cantidad in filas)

print("RDD:", formatear_conteos(res_rdd))
print("DF: ", formatear_conteos([(r["canal"], r["count"]) for r in res_df]))
print(f"Mejor de 4 vueltas RDD: {min(tiempos_rdd[1:]):.3f} s")
print(f"Mejor de 4 vueltas DF:  {min(tiempos_df[1:]):.3f} s")
spark.stop()
