from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

spark = SparkSession.builder.appName("opiniones").getOrCreate()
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

# Suma cada producto del pedido y rompe empates por nombre.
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
print("opiniones:", ratings.count(),
      "usuarios:", ratings.select("user").distinct().count(),
      "productos:", ratings.select("item").distinct().count())
print("opiniones por usuario: media",
      round(ratings.groupBy("user").count().agg(F.mean("count")).first()[0], 2))

train, test = ratings.randomSplit([0.8, 0.2], seed=42)
evaluador = RegressionEvaluator(metricName="rmse", labelCol="puntuacion",
                                predictionCol="prediction")
media = train.agg(F.mean("puntuacion")).first()[0]
print("referencia (media):", round(evaluador.evaluate(
    test.withColumn("prediction", F.lit(media))), 4))

als = ALS(userCol="user", itemCol="item", ratingCol="puntuacion",
          rank=10, regParam=0.1, maxIter=10, seed=42, coldStartStrategy="drop")
pred = als.fit(train).transform(test)
print("ALS con drop: RMSE", round(evaluador.evaluate(pred), 4),
      "predicciones:", pred.count(), "de", test.count())

als_nan = ALS(userCol="user", itemCol="item", ratingCol="puntuacion",
              rank=10, regParam=0.1, maxIter=10, seed=42)
pred_nan = als_nan.fit(train).transform(test)
print("ALS sin drop: RMSE", evaluador.evaluate(pred_nan),
      "NaN:", pred_nan.filter(F.isnan("prediction")).count(), "de", pred_nan.count())
