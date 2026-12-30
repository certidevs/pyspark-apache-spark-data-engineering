from decimal import Decimal

from pyspark.sql import Observation, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StructField, StructType

spark = (
    SparkSession.builder.appName("acumuladores")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# 100 importes negativos y 100 nulos
filas = []
for i in range(1_000):
    importe = Decimal("10.00")
    if i % 10 == 0:
        importe = Decimal("-5.00")
    elif i % 10 == 5:
        importe = None
    filas.append((i, importe))
rdd = spark.sparkContext.parallelize(filas)

contador = spark.sparkContext.accumulator(0)


def contar(fila):
    if fila[1] is None or fila[1] < 0:
        contador.add(1)
    return fila


rdd.map(contar).count()
print(f"Tras una acción: {contador.value} no válidas")
rdd.map(contar).count()
print(f"Tras dos acciones: {contador.value} no válidas")

contador = spark.sparkContext.accumulator(0)
rdd.foreach(contar)
print(f"Con foreach: {contador.value} no válidas")

esquema = StructType([
    StructField("id", IntegerType()),
    StructField("importe", DecimalType(10, 2)),
])
observacion = Observation()
condicion = F.col("importe").isNull() | (F.col("importe") < 0)
observado = spark.createDataFrame(filas, esquema).observe(
    observacion,
    F.sum(F.when(condicion, 1).otherwise(0)).alias("no_validas"),
)
print(f"Filas totales: {observado.count()}")
print(f"Con Observation: {observacion.get['no_validas']} no válidas")
spark.stop()
