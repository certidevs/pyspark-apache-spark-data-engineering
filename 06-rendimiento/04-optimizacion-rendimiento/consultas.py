from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("informe")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.parquet("tablas/ventas_3m")
canales = spark.createDataFrame(
    [(0, "Web"), (1, "App"), (2, "Tienda")], "canal long, nombre string"
)

huella = F.col("descripcion")
for _ in range(5):
    huella = F.sha2(huella, 512)
control = F.substring(huella, 1, 1).alias("control")
columnas = ["nombre", "categoria", "importe", control]


@F.udf("boolean")
def es_segundo_anio(dia):
    return dia >= 365


segundo_anio = F.col("dia") >= 365

lento = (
    ventas.repartition(16, "ciudad")
    .join(canales, "canal")
    .filter(es_segundo_anio("dia"))
    .select(columnas)
)
filtro = (
    ventas.repartition(16, "ciudad")
    .filter(segundo_anio)
    .join(canales, "canal")
    .select(columnas)
)
sin_reparto = ventas.filter(segundo_anio).join(canales, "canal").select(columnas)
difusion = (
    ventas.filter(segundo_anio).join(F.broadcast(canales), "canal").select(columnas)
)


def informe(base):
    for claves in (["nombre"], ["categoria"], ["nombre", "categoria"]):
        base.groupBy(claves).agg(F.sum("importe"), F.max("control")).collect()
