from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("coma-comillas")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

esquema = spark.read.csv("datos/ventas.csv", header=True).schema
linea = (
    '50001,2024-01-01,Barcelona,Web,Ropa,'
    '"Chaqueta Cumbre, talla L",1,149.90,0.0,149.90'
)

partes = sc.parallelize([linea]).map(lambda l: l.split(",")).first()
print("split -> columnas:", len(partes), "producto:", partes[5], "importe:", partes[9])

fila = (
    spark.createDataFrame([(linea,)], ["raw"])
    .select(F.from_csv("raw", esquema.simpleString()).alias("v"))
    .select("v.*")
    .first()
)
print("CSV   -> producto:", fila["producto"], "importe:", fila["importe"])
spark.stop()
