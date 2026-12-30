import os

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("jdbc-ventas")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
ventas = spark.read.parquet("salida/ventas")
ventas.write.mode("overwrite").jdbc(
    "jdbc:postgresql://localhost:5432/brujula",
    "ventas",
    properties={
        "user": "brujula",
        "password": os.environ["DB_PASSWORD"],
        "driver": "org.postgresql.Driver",
    },
)
spark.stop()
