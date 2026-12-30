from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("pivot-meses")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("ERROR")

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

# Calentar la sesión para no contar tareas iniciales
t1.agg(F.sum("importe")).collect()

sc.setJobGroup("sin_lista", "Pivot sin lista")
t1.groupBy("categoria").pivot("mes").agg(F.sum("importe")).collect()
n_sin = len(sc.statusTracker().getJobIdsForGroup("sin_lista"))

sc.setJobGroup("con_lista", "Pivot con lista")
tabla = t1.groupBy("categoria").pivot("mes", meses).agg(F.sum("importe"))
tabla.orderBy("categoria").show()
n_con = len(sc.statusTracker().getJobIdsForGroup("con_lista"))

print(f"Trabajos sin lista de meses: {n_sin}")
print(f"Trabajos con lista de meses: {n_con}")
spark.stop()
