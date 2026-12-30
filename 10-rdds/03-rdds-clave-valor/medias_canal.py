from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("medias-canal")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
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

media_mal = sorted(pares.reduceByKey(lambda a, b: (a + b) / 2).collect())
print("MAL reduceByKey:", [(k, round(v, 2)) for k, v in media_mal])

sumas_cuentas = pares.aggregateByKey(
    (Decimal("0"), 0),
    lambda acc, v: (acc[0] + v, acc[1] + 1),
    lambda a, b: (a[0] + b[0], a[1] + b[1]),
)
media_bien = sorted(
    sumas_cuentas.mapValues(lambda sc_: round(sc_[0] / sc_[1], 2)).collect()
)
print("BIEN aggByKey:  ", media_bien)

df = spark.read.csv("datos/ventas.csv", header=True)
df = df.withColumn("importe", F.col("importe").cast("decimal(10,2)"))
media_df = [
    (r["canal"], round(r["media"], 2))
    for r in df.groupBy("canal")
    .agg(F.avg("importe").alias("media"))
    .orderBy("canal")
    .collect()
]
print("BIEN F.avg:     ", media_df)
spark.stop()
