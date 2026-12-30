import io
from contextlib import redirect_stdout

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("parquet").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
esquema = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
)
ventas = spark.read.schema(esquema).option("header", True).csv("datos/ventas.csv")
ventas.limit(5).write.mode("overwrite").parquet("salida/ventas5.parquet")
parquet = spark.read.parquet("salida/ventas5.parquet")
print("Filas de Parquet:", parquet.count())
parquet.printSchema()

for nombre, df in (("CSV", ventas), ("Parquet", parquet)):
    salida = io.StringIO()
    with redirect_stdout(salida):
        df.filter("canal = 'Web'").explain()
    linea = next(l.strip() for l in salida.getvalue().splitlines() if "PushedFilters" in l)
    filtros = linea.split("PushedFilters:", 1)[1].split(", ReadSchema:", 1)[0].strip()
    print(nombre, "PushedFilters:", filtros)
