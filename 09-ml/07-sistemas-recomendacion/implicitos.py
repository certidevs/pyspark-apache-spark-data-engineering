from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS

spark = SparkSession.builder.appName("implicitos").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")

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

# Una compra es una senal positiva: cuantas unidades compro, no una nota.
compras = (ventas.join(pedidos.select("pedido_id", "cliente_id"), "pedido_id")
           .join(productos, "producto")
           .groupBy("cliente_id", "producto_id")
           .agg(F.sum("unidades").cast("double").alias("puntuacion"))
           .withColumnRenamed("cliente_id", "user")
           .withColumnRenamed("producto_id", "item"))
print("interacciones implicitas:", compras.count())
als = ALS(userCol="user", itemCol="item", ratingCol="puntuacion",
          rank=10, regParam=0.1, maxIter=10, seed=42,
          implicitPrefs=True, coldStartStrategy="drop")
modelo = als.fit(compras)
print("top-3 implicito para el cliente 24:")
modelo.recommendForAllUsers(3).filter(F.col("user") == 24) \
    .selectExpr("user", "recommendations").show(truncate=False)
