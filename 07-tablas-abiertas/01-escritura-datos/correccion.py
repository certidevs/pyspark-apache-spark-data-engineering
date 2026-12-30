import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

modo = sys.argv[1] if len(sys.argv) > 1 else "static"
spark = (
    SparkSession.builder.appName("correccion-mes")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
ESQUEMA = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string, "
    "producto string, unidades int, precio decimal(10,2), descuento decimal(4,2), "
    "importe decimal(10,2)"
)
enero = spark.read.csv("datos/ventas.csv", header=True, schema=ESQUEMA)
enero = enero.filter((F.year("fecha") == 2024) & (F.month("fecha") == 1))
enero = enero.withColumns(
    {"anio": F.lit(2024), "mes": F.lit(1), "unidades": F.col("unidades") + 1}
)
enero = enero.withColumn(
    "importe",
    F.round(F.col("unidades") * F.col("precio") * (1 - F.col("descuento")), 2).cast("decimal(10,2)"),
)
enero.write.mode("overwrite").option(
    "partitionOverwriteMode", modo
).partitionBy("anio", "mes").parquet("salida/ventas")
total = spark.read.parquet("salida/ventas")
print(f"Modo {modo}: la tabla queda con {total.count()} filas")
enero_leido = total.filter((F.col("anio") == 2024) & (F.col("mes") == 1))
print(f"Enero de 2024 tras la corrección: {enero_leido.count()} filas, "
      f"{enero_leido.agg(F.sum('importe')).first()[0]} euros")
spark.stop()
