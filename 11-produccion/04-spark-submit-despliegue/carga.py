import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--canal", choices=["Web", "App", "Tienda"])
args = parser.parse_args()

spark = (
    SparkSession.builder.appName("brujula-submit")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
ventas = spark.read.csv(
    "datos/ventas.csv",
    header=True,
    schema=(
        "pedido_id int, fecha date, ciudad string, canal string, "
        "categoria string, producto string, unidades int, "
        "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)"
    ),
)
if args.canal:
    ventas = ventas.filter(F.col("canal") == args.canal)
print(f"Canal: {args.canal or 'todos'}")
print(f"Líneas: {ventas.count()}")
ventas.groupBy("canal").agg(F.sum("importe").alias("total")).orderBy(
    F.desc("total")
).show(truncate=False)
spark.stop()
