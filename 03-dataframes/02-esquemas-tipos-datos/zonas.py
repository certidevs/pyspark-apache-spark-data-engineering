from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("zonas")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

df = spark.createDataFrame([("2025-01-15 10:00:00",)], "s string")
df = df.withColumn("con_zona", F.to_timestamp("s"))
df = df.withColumn("sin_zona", F.to_timestamp_ntz("s"))

print("Zona Europe/Madrid:")
df.show()
spark.conf.set("spark.sql.session.timeZone", "UTC")
print("Zona UTC:")
df.show()
