from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

spark = (
    SparkSession.builder.appName("broadcast-udf")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# Descuento por canal
descuentos_bc = spark.sparkContext.broadcast(
    {"Web": Decimal("0.10"), "App": Decimal("0.05"), "Tienda": Decimal("0.0")}
)


@F.udf("decimal(10,2)")
def descuento_canal(canal):
    return descuentos_bc.value.get(canal, Decimal("0.0"))


esquema = StructType([
    StructField("canal", StringType()),
    StructField("importe", DecimalType(10, 2)),
])
ventas = spark.createDataFrame(
    [
        ("Web", Decimal("100.00")),
        ("App", Decimal("100.00")),
        ("Tienda", Decimal("100.00")),
    ],
    esquema,
)
resultado = ventas.withColumn("descuento", descuento_canal(F.col("canal")))
final = F.col("importe") * (1 - F.col("descuento"))
resultado.withColumn("con_descuento", final.cast("decimal(10,2)")).show()
descuentos_bc.unpersist()
spark.stop()
