from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("leer_kafka")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

mensajes = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
    .option("subscribe", "pedidos")
    .option("startingOffsets", "earliest")
    .load()
)
mensajes.printSchema()

consulta = (
    mensajes.select(F.col("value").cast("string").alias("texto"))
    .writeStream.format("console")
    .option("numRows", 3)
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()
