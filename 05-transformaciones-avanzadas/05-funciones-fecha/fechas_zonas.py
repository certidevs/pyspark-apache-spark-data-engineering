from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("fechas-zonas")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Leer una marca UTC con 'Z' literal pierde la zona; XXX la interpreta bien
iso = spark.createDataFrame([("2025-01-15T10:00:00Z",)], ["ts_raw"])
iso.select(
    "ts_raw",
    F.to_timestamp("ts_raw", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("con_Z_comillas"),
    F.to_timestamp("ts_raw", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("con_XXX"),
).show(truncate=False)

# Cambiar la zona de la sesión mueve un pedido de día
tarde = spark.createDataFrame([("2025-11-30T23:30:00Z",)], ["ts_raw"])
patron = "yyyy-MM-dd'T'HH:mm:ssXXX"
spark.conf.set("spark.sql.session.timeZone", "UTC")
dia_utc = tarde.select(F.to_date(F.to_timestamp("ts_raw", patron))).first()[0]
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")
dia_mad = tarde.select(F.to_date(F.to_timestamp("ts_raw", patron))).first()[0]
print("Día en UTC:          ", dia_utc)
print("Día en Europe/Madrid:", dia_mad)
spark.stop()
