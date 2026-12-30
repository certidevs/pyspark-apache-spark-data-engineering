from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.clustering import GaussianMixture
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.functions import vector_to_array

spark = SparkSession.builder.appName("gaussian-mixture").getOrCreate()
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

# Recencia al 1 de enero de 2026, un día después de la última venta.
historial = ventas.join(pedidos.select("pedido_id", "cliente_id"), "pedido_id")
rfm = historial.groupBy("cliente_id").agg(
    F.datediff(F.lit("2026-01-01"), F.max("fecha")).alias("recencia"),
    F.countDistinct("pedido_id").alias("frecuencia"),
    F.sum("importe").alias("importe"),
)
print("clientes con compras:", rfm.count())

evaluador = ClusteringEvaluator(
    featuresCol="features_escaladas", metricName="silhouette",
    distanceMeasure="squaredEuclidean")

def segmentar(k):
    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=["recencia", "frecuencia", "importe"],
                        outputCol="features"),
        StandardScaler(inputCol="features", outputCol="features_escaladas",
                       withMean=True, withStd=True),
        GaussianMixture(k=k, seed=42, featuresCol="features_escaladas"),
    ])
    modelo = pipeline.fit(rfm)
    pred = modelo.transform(rfm)
    print(f"k={k}: silueta {evaluador.evaluate(pred):.4f}")
    pred.groupBy("prediction").agg(
        F.round(F.mean("recencia"), 1).alias("recencia_media"),
        F.round(F.mean("frecuencia"), 2).alias("frecuencia_media"),
        F.round(F.mean("importe"), 2).alias("importe_medio"),
        F.count("*").alias("n")).orderBy("prediction").show()
    if k == 3:
        pred = pred.withColumn("probabilidades", vector_to_array("probability"))
        pred.filter(F.col("cliente_id").isin(5, 2)) \
            .select("cliente_id", "prediction", "probabilidades") \
            .orderBy("cliente_id").show(truncate=False)
        print("clientes sin grupo con confianza >= 0.60:",
              pred.filter(F.array_max("probabilidades") < 0.60).count())

segmentar(2)
segmentar(3)
