from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator

spark = SparkSession.builder.appName("movielens").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")

ratings = spark.read.schema("user int, item int, puntuacion double, timestamp long") \
    .option("header", True).csv("datos/ratings.csv")
print("puntuaciones:", ratings.count(),
      "usuarios:", ratings.select("user").distinct().count(),
      "peliculas:", ratings.select("item").distinct().count())
print("puntuaciones por usuario: media",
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
