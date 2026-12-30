from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructField, StructType

spark = SparkSession.builder.appName("anidados").getOrCreate()

producto = StructType(
    [
        StructField("producto", StringType(), True),
        StructField("uds", IntegerType(), True),
    ]
)
esquema = StructType(
    [
        StructField("canal", StringType(), True),
        StructField("lineas", ArrayType(producto), True),
    ]
)
filas = [("Web", [("Botas Aneto", 2), ("Mapa plegable Pirineos", 1)])]
df = spark.createDataFrame(filas, esquema)
df.printSchema()
df.show()
