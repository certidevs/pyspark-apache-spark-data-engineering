from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("pivot-nulos")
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
enero_tienda = ventas.filter(
    (F.date_format("fecha", "yyyy-MM") == "2025-01") & (F.col("canal") == "Tienda")
)
cats = ["Acampada", "Calzado", "Mochilas"]
cruce = (
    enero_tienda.groupBy("ciudad")
    .pivot("categoria", cats)
    .agg(F.sum("importe"))
    .orderBy("ciudad")
)

cruce.show()
media_nulos = cruce.agg(F.round(F.avg("Acampada"), 2)).first()[0]
media_ceros = cruce.fillna(0).agg(F.round(F.avg("Acampada"), 2)).first()[0]
print(f"Media de Acampada con nulos: {media_nulos}")
print(f"Media de Acampada con ceros: {media_ceros}")
spark.stop()
