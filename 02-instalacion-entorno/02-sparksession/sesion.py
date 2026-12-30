from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("brujula-sesion")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("version:", spark.version)
print("timeZone:", spark.conf.get("spark.sql.session.timeZone"))
print("shuffle.partitions inicial:", spark.conf.get("spark.sql.shuffle.partitions"))
spark.stop()
