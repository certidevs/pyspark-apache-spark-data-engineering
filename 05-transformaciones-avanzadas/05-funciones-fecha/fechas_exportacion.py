from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("fechas-exportacion")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
fecha_raw = F.col("`Fecha `")

con_fecha = exp.select(
    F.col("`Nº Pedido`").alias("pedido_id"),
    fecha_raw.alias("fecha_raw"),
    F.coalesce(
        F.try_to_date(fecha_raw, "dd/MM/yyyy"),
        F.try_to_date(fecha_raw, "yyyy-MM-dd"),
    ).alias("fecha"),
)

con_fecha.show(5)
print("Total filas:", con_fecha.count())
print("Fechas perdidas:", con_fecha.filter(F.col("fecha").isNull()).count())
spark.stop()
