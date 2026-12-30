from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS

spark = SparkSession.builder.appName("recomendar").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")

opiniones = spark.read.schema("pedido_id int, puntuacion double") \
    .option("header", True).csv("datos/opiniones.csv")
pedidos = spark.read.schema(
    "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
).option("header", True).csv("datos/pedidos.csv")
ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")
productos = spark.read.schema("producto_id int, producto string, categoria string") \
    .option("header", True).csv("datos/productos.csv")

importe_producto = ventas.groupBy("pedido_id", "producto").agg(
    F.sum("importe").alias("importe_producto"))
orden_pedido = Window.partitionBy("pedido_id").orderBy(
    F.desc("importe_producto"), F.asc("producto"))
prod = (importe_producto.withColumn("orden", F.row_number().over(orden_pedido))
        .filter(F.col("orden") == 1).select("pedido_id", "producto"))
ratings = (opiniones.join(pedidos.select("pedido_id", "cliente_id"), "pedido_id")
           .join(prod, "pedido_id").join(productos, "producto")
           .withColumnRenamed("cliente_id", "user")
           .withColumnRenamed("producto_id", "item"))
als = ALS(userCol="user", itemCol="item", ratingCol="puntuacion",
          rank=10, regParam=0.1, maxIter=10, seed=42, coldStartStrategy="drop")
modelo = als.fit(ratings)
print("top-3 para el cliente 24:")
modelo.recommendForAllUsers(3).filter(F.col("user") == 24) \
    .selectExpr("user", "recommendations").show(truncate=False)
print("más vendidos, reserva para quien no tiene historial:")
ventas.groupBy("producto").agg(F.sum("unidades").alias("unidades")) \
    .orderBy(F.desc("unidades")).show(5)
