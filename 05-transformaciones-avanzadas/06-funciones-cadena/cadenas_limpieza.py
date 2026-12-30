from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("cadenas-limpieza")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")

antes = exp.filter(F.col("Ciudad").isNotNull()).select("Ciudad").distinct().count()
limpia = exp.withColumn("ciudad_limpia", F.initcap(F.trim("Ciudad")))
despues = (
    limpia.filter(F.col("ciudad_limpia").isNotNull())
    .select("ciudad_limpia")
    .distinct()
    .count()
)
print("Ciudades distintas antes:", antes, "despues:", despues)
(
    limpia.filter(F.col("ciudad_limpia").isNotNull())
    .select("ciudad_limpia")
    .distinct()
    .orderBy("ciudad_limpia")
    .show(truncate=False)
)

imp_raw = F.col("`Importe (EUR)`")
imp = exp.select(
    imp_raw.alias("importe_raw"),
    F.regexp_replace(F.regexp_replace(imp_raw, r"\s*€", ""), ",", ".")
    .try_cast("decimal(10,2)")
    .alias("importe"),
)
imp.show(5, truncate=False)
print("Importes perdidos (NULL):", imp.filter(F.col("importe").isNull()).count())
spark.stop()
