from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("unpivot-meses")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema)
t1 = (
    ventas.filter((F.year("fecha") == 2025) & (F.month("fecha") <= 3))
    .withColumn("mes", F.date_format("fecha", "yyyy-MM"))
)
meses = ["2025-01", "2025-02", "2025-03"]
ancha = t1.groupBy("categoria").pivot("mes", meses).agg(F.sum("importe"))

larga = ancha.unpivot(
    ids="categoria",
    values=meses,
    variableColumnName="mes",
    valueColumnName="importe",
)
larga.orderBy("categoria", "mes").show(6)
print(f"Filas largas: {larga.count()}")
print(f"Total tras unpivot: {larga.agg(F.sum('importe')).first()[0]}")

# melt hace lo mismo: es otro nombre para unpivot
larga_melt = ancha.melt(
    ids="categoria",
    values=meses,
    variableColumnName="mes",
    valueColumnName="importe",
)
print(f"Filas con melt: {larga_melt.count()}")
spark.stop()
