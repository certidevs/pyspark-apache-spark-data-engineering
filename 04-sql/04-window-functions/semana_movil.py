from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("semana-movil")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    "datos/ventas.csv", header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, "
    "categoria string, producto string, unidades int, "
    "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)
diario = ventas.groupBy("fecha", "canal").agg(
    F.sum("importe").cast("decimal(10,2)").alias("importe")
)

def web_primeros_dias(ventana):
    return diario.withColumn(
        "semana", F.sum("importe").over(ventana).cast("decimal(10,2)")
    ).filter((F.col("canal") == "Web") & (F.col("fecha") <= "2024-01-10"))


segundos = Window.partitionBy("canal").orderBy(F.unix_timestamp("fecha"))
dias = Window.partitionBy("canal").orderBy(F.unix_date("fecha"))

print("En segundos (unix_timestamp):")
web_primeros_dias(segundos.rangeBetween(-6, 0)).show()
print("En días (unix_date):")
web_primeros_dias(dias.rangeBetween(-6, 0)).show()
spark.stop()
