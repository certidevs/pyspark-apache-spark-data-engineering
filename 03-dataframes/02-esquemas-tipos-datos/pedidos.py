from pyspark.sql import SparkSession
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
)

spark = SparkSession.builder.appName("pedidos")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

esquema = StructType(
    [
        StructField("pedido_id", IntegerType(), True),
        StructField("cliente_id", IntegerType(), True),
        StructField("fecha", TimestampNTZType(), True),
        StructField("canal", StringType(), True),
        StructField("estado", StringType(), True),
    ]
)

pedidos = spark.read.schema(esquema).option("header", True).csv("datos/pedidos.csv")
print("Con StructType:", pedidos.count())
pedidos.printSchema()
