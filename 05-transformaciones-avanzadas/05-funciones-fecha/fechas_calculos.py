from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("fechas-calculos")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.createDataFrame(
    [("2025-01-31", "2025-02-09")], ["cierre_enero", "domingo"]
).select(
    F.to_date("cierre_enero").alias("cierre_enero"),
    F.to_date("domingo").alias("domingo"),
)

df.select(
    F.add_months("cierre_enero", 1).alias("mas_1_mes"),
    F.date_trunc("week", "domingo").alias("inicio_semana"),
    F.date_diff("domingo", "cierre_enero").alias("dias"),
    F.dayofweek("domingo").alias("dayofweek"),
    F.weekday("domingo").alias("weekday"),
).show(truncate=False)
spark.stop()
