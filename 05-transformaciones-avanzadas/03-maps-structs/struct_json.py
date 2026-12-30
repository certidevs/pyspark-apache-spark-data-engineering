from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

spark = (
    SparkSession.builder.appName("struct-json")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema_cli = (
    "cliente_id INT, nombre STRING, ciudad STRING, fecha_alta DATE, captacion STRING"
)
clientes = spark.read.csv("datos/clientes.csv", header=True, schema=esquema_cli)
con_json = clientes.orderBy("cliente_id").limit(3).select(
    "cliente_id",
    F.to_json(F.struct(F.col("ciudad"), F.lit("España").alias("pais"))).alias(
        "dir_json"
    ),
)

esquema_mal = StructType([
    StructField("ciuddad", StringType()),
    StructField("pais", StringType()),
])
esquema_bien = StructType([
    StructField("ciudad", StringType()),
    StructField("pais", StringType()),
])

con_json.select("cliente_id", "dir_json").show(truncate=False)
con_json.select(
    "cliente_id",
    F.from_json("dir_json", esquema_mal).alias("con_errata"),
    F.from_json("dir_json", esquema_bien).alias("correcto"),
).show(truncate=False)
spark.stop()
