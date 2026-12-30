from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("equivalencias-rdd-df")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
filas_rdd = lineas.filter(lambda l: l != cabecera).map(lambda l: l.split(","))

df = spark.read.csv("datos/ventas.csv", header=True, inferSchema=False)
df = df.withColumn("importe", F.col("importe").cast("decimal(10,2)"))

# filter + map + distinct
cats_rdd = sorted(
    filas_rdd.filter(lambda p: p[3] == "Web").map(lambda p: p[4]).distinct().collect()
)
cats_df = [
    r["categoria"]
    for r in df.filter(F.col("canal") == "Web")
    .select("categoria")
    .distinct()
    .orderBy("categoria")
    .collect()
]
assert cats_rdd == cats_df
print("Categorías RDD:", ", ".join(cats_rdd))
print("Categorías DF: ", ", ".join(cats_df))

# flatMap vs explode(split(...))
palabras_rdd = (
    filas_rdd.map(lambda p: p[5])
    .distinct()
    .flatMap(lambda nombre: nombre.lower().split())
    .distinct()
    .count()
)
palabras_df = (
    df.select("producto")
    .distinct()
    .select(F.explode(F.split(F.lower("producto"), " ")).alias("palabra"))
    .distinct()
    .count()
)
assert palabras_rdd == palabras_df
print("Palabras únicas RDD:", palabras_rdd, "| DF:", palabras_df)
spark.stop()
