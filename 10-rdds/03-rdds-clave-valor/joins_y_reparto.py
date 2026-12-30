from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("joins-y-reparto")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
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
totales = pares.reduceByKey(lambda a, b: a + b)
objetivos = sc.parallelize([
    ("Web", Decimal("450000")),
    ("App", Decimal("250000")),
    ("Mayorista", Decimal("50000")),
])

print("join:         ", sorted(totales.join(objetivos).collect()))
print("leftOuterJoin:", sorted(totales.leftOuterJoin(objetivos).collect()))
cg = [(k, (list(a), list(b))) for k, (a, b) in totales.cogroup(objetivos).collect()]
print("cogroup:      ", sorted(cg))

repartido = pares.partitionBy(4)
doble_val = repartido.mapValues(lambda v: v * 2)
doble_map = repartido.map(lambda kv: (kv[0], kv[1] * 2))
print("original  partitioner:", repartido.partitioner is not None)
print("mapValues partitioner:", doble_val.partitioner is not None)
print("map       partitioner:", doble_map.partitioner is not None)

# Equivalente con DataFrame
df = spark.read.csv("datos/ventas.csv", header=True)
df = df.withColumn("importe", F.col("importe").cast("decimal(10,2)"))
tot_df = df.groupBy("canal").agg(F.sum("importe").alias("total"))
obj_df = spark.createDataFrame(
    [
        ("Web", Decimal("450000.00")),
        ("App", Decimal("250000.00")),
        ("Mayorista", Decimal("50000.00")),
    ],
    "canal string, objetivo decimal(10,2)",
)
unido = tot_df.join(obj_df, "canal", "left").orderBy("canal").collect()
print("DF left join:", [(r["canal"], r["total"], r["objetivo"]) for r in unido])
spark.stop()
