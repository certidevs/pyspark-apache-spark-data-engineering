from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("nulos-join")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

izq = spark.createDataFrame(
    [(1, "Madrid"), (2, None), (3, "Bilbao")], ["id", "ciudad"]
)
der = spark.createDataFrame(
    [("Madrid", "Centro"), (None, "Sin destino")], ["ciudad", "zona"]
)

print("Join con == :")
izq.join(der, izq["ciudad"] == der["ciudad"], "left").orderBy("id").show()

print("Join con eqNullSafe (<=>):")
izq.join(der, izq["ciudad"].eqNullSafe(der["ciudad"]), "left").orderBy("id").show()
spark.stop()
