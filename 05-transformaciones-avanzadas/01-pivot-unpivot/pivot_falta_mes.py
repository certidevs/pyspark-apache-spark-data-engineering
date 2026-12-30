from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("pivot-falta-mes")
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

total_real = t1.agg(F.sum("importe")).first()[0]
incompleto = (
    t1.groupBy("categoria")
    .pivot("mes", ["2025-01", "2025-02"])
    .agg(F.sum("importe"))
)
suma_cols = F.coalesce(F.col("2025-01"), F.lit(0)) + F.coalesce(
    F.col("2025-02"), F.lit(0)
)
total_pivot = incompleto.agg(F.sum(suma_cols)).first()[0]

incompleto.orderBy("categoria").show()
print(f"Total real del trimestre: {total_real}")
print(f"Total con lista incompleta: {total_pivot}")
print(f"Diferencia perdida: {total_real - total_pivot}")
spark.stop()
