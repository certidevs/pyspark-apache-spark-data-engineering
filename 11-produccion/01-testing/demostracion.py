from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual

spark = (
    SparkSession.builder.master("local[2]")
    .appName("demostracion-pruebas")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def motivo(error):
    lineas = [linea.strip() for linea in str(error).splitlines() if linea.strip()]
    return next((linea for linea in lineas if "DIFFERENT" in linea), lineas[0])


actual = spark.createDataFrame(
    [(1, Decimal("10000.00")), (2, Decimal("20.00"))],
    "pedido_id int, importe decimal(10,2)",
)
esperado = spark.createDataFrame(
    [(2, Decimal("20.00")), (1, Decimal("10000.01"))],
    "pedido_id int, importe decimal(10,2)",
)
assertDataFrameEqual(actual, esperado)
print("Comparación tolerante: pasa, aunque el importe cambia en 0,01 €")
try:
    assertDataFrameEqual(actual, esperado, checkRowOrder=True, rtol=0, atol=0)
except AssertionError as error:
    print("Comparación exacta: falla")
    print("Motivo:", motivo(error))
spark.stop()
