from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("brujula-configuracion")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Zona horaria en código:", spark.conf.get("spark.sql.session.timeZone"))
spark.stop()
