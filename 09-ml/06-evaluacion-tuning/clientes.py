from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (BinaryClassificationEvaluator,
                                   MulticlassClassificationEvaluator)
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler

spark = SparkSession.builder.appName("clientes").getOrCreate()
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

CORTE = "2025-01-01"
ped_cliente = pedidos.select("pedido_id", "cliente_id")
historial = ventas.filter(F.col("fecha") < CORTE).join(ped_cliente, "pedido_id")
canal_hab = (
    pedidos.filter(F.to_date("fecha") < CORTE)
    .groupBy("cliente_id").agg(F.mode("canal", deterministic=True).alias("canal_hab"))
)
ultima = historial.groupBy("cliente_id").agg(F.max("fecha").alias("ultima_fecha"))
feats = (
    historial.groupBy("cliente_id")
    .agg(F.countDistinct("pedido_id").alias("n_pedidos"),
         F.sum("importe").alias("gasto"))
    .join(ultima, "cliente_id").join(canal_hab, "cliente_id")
    .withColumn("dias_desde_ultima", F.datediff(F.lit(CORTE), F.col("ultima_fecha")))
)
futuro = (
    ventas.filter((F.col("fecha") >= CORTE) & (F.col("fecha") < "2025-04-01"))
    .join(ped_cliente, "pedido_id")
)
clientes = (
    feats.join(futuro.select("cliente_id").distinct().withColumn("volvio", F.lit(1.0)),
               "cliente_id", "left")
    .fillna({"volvio": 0.0})
)
train, test = clientes.randomSplit([0.8, 0.2], seed=42)
print("train:", train.count(), "test:", test.count())
print("proporcion que vuelve en train:",
      round(train.agg(F.mean("volvio")).first()[0], 4))
print("proporcion que vuelve en test:",
      round(test.agg(F.mean("volvio")).first()[0], 4))

pipeline = Pipeline(stages=[
    StringIndexer(inputCol="canal_hab", outputCol="canal_idx"),
    VectorAssembler(inputCols=["dias_desde_ultima", "n_pedidos", "gasto", "canal_idx"],
                    outputCol="features"),
    StandardScaler(inputCol="features", outputCol="features_escaladas",
                   withMean=True, withStd=True),
    LogisticRegression(labelCol="volvio", featuresCol="features_escaladas",
                       maxIter=100),
])
train_base, validacion = train.randomSplit([0.8, 0.2], seed=7)
pred = pipeline.fit(train_base).transform(validacion)

auc_pr = BinaryClassificationEvaluator(
    labelCol="volvio", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
evaluador = MulticlassClassificationEvaluator(
    labelCol="volvio", predictionCol="prediction")
print("AUC-PR en validacion:", round(auc_pr.evaluate(pred), 4))
print("recall de los que vuelven:",
      round(evaluador.evaluate(pred, {evaluador.metricName: "recallByLabel",
                                       evaluador.metricLabel: 1.0}), 4))
print("precision de los que vuelven:",
      round(evaluador.evaluate(pred, {evaluador.metricName: "precisionByLabel",
                                       evaluador.metricLabel: 1.0}), 4))
log_loss = MulticlassClassificationEvaluator(
    labelCol="volvio", probabilityCol="probability", metricName="logLoss")
print("logLoss en validacion:", round(log_loss.evaluate(pred), 4))
pred.groupBy("volvio", "prediction").agg(F.count("*").alias("casos")) \
    .orderBy("volvio", "prediction").show()
