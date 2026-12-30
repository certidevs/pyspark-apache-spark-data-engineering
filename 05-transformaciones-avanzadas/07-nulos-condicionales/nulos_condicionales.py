from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("nulos-condicionales")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
imp_raw = F.col("`Importe (EUR)`")
df = exp.withColumn("ciudad_limpia", F.initcap(F.trim("Ciudad"))).withColumn(
    "importe",
    F.regexp_replace(F.regexp_replace(imp_raw, r"\s*€", ""), ",", ".").try_cast(
        "decimal(10,2)"
    ),
)

con_hueco = df.withColumn(
    "importe_ciudad",
    F.when(F.col("ciudad_limpia").isNotNull(), F.col("importe")),
)
con_hueco.select(
    F.count("*").alias("filas"),
    F.count("importe_ciudad").alias("no_nulos"),
    F.round(F.avg("importe_ciudad"), 2).alias("media_con_nulos"),
    F.round(F.avg(F.coalesce("importe_ciudad", F.lit(0))), 2).alias("media_con_ceros"),
).show()

clasif = df.select(
    F.when(F.col("ciudad_limpia") == "Madrid", "Local")
    .when(F.col("ciudad_limpia").isNotNull(), "Otras")
    .alias("sin_otherwise"),
    F.when(F.col("ciudad_limpia") == "Madrid", "Local")
    .when(F.col("ciudad_limpia").isNotNull(), "Otras")
    .otherwise("Desconocida")
    .alias("con_otherwise"),
)
clasif.groupBy("sin_otherwise", "con_otherwise").count().orderBy(
    F.desc("count")
).show()

n_cero = df.fillna(0, subset=["ciudad_limpia"]).filter(
    F.col("ciudad_limpia").isNull()
).count()
cat_nd = df.withColumn("cat_limpia", F.nullif(F.col("Categoría"), F.lit("N/D")))
print("Nulos tras fillna(0) en texto:", n_cero)
print("Categoría NULL tras nullif:   ", cat_nd.filter(F.col("cat_limpia").isNull()).count())
spark.stop()
