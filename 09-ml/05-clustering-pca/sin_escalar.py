from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator

spark = SparkSession.builder.appName("sin_escalar").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")

ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")
pedidos = spark.read.schema(
    "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
).option("header", True).csv("datos/pedidos.csv")

historial = ventas.join(pedidos.select("pedido_id", "cliente_id"), "pedido_id")
rfm = historial.groupBy("cliente_id").agg(
    F.datediff(F.lit("2026-01-01"), F.max("fecha")).alias("recencia"),
    F.countDistinct("pedido_id").alias("frecuencia"),
    F.sum("importe").alias("importe"),
)
rangos = rfm.agg(F.min("recencia"), F.max("recencia"), F.min("frecuencia"),
                 F.max("frecuencia"), F.max("importe")).first()
print("recencia de", rangos[0], "a", rangos[1], "días, frecuencia de",
      rangos[2], "a", rangos[3], "pedidos, importe hasta",
      round(rangos[4], 2), "euros")

evaluador = ClusteringEvaluator(
    featuresCol="features", metricName="silhouette",
    distanceMeasure="squaredEuclidean")
pipeline = Pipeline(stages=[
    VectorAssembler(inputCols=["recencia", "frecuencia", "importe"],
                    outputCol="features"),
    KMeans(k=2, seed=42),
])
modelo = pipeline.fit(rfm)
pred = modelo.transform(rfm)
print(f"sin escalar, k=2: silueta {evaluador.evaluate(pred):.4f}")
pred.groupBy("prediction").agg(
    F.round(F.mean("recencia"), 1).alias("recencia_media"),
    F.round(F.mean("frecuencia"), 2).alias("frecuencia_media"),
    F.round(F.mean("importe"), 2).alias("importe_medio"),
    F.count("*").alias("n")).orderBy("prediction").show()
