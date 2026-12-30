import statistics
import time

from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler

spark = SparkSession.builder.appName("tvs").getOrCreate()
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
print("train:", train.count(), "test reservado:", test.count())

def pipeline_lr(modelo):
    return Pipeline(stages=[
        StringIndexer(inputCol="canal_hab", outputCol="canal_idx"),
        VectorAssembler(
            inputCols=["dias_desde_ultima", "n_pedidos", "gasto", "canal_idx"],
            outputCol="features"),
        StandardScaler(inputCol="features", outputCol="features_escaladas",
                       withMean=True, withStd=True),
        modelo,
    ])

rf = RandomForestClassifier(labelCol="volvio", featuresCol="features_escaladas",
                            seed=42)
param_grid = (
    ParamGridBuilder()
    .addGrid(rf.numTrees, [10, 30])
    .addGrid(rf.maxDepth, [3, 5])
    .build()
)
print("ajustes candidatos por pasada:", len(param_grid))
evaluador = BinaryClassificationEvaluator(
    labelCol="volvio", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
tvs = TrainValidationSplit(
    estimator=pipeline_lr(rf), estimatorParamMaps=param_grid,
    evaluator=evaluador, trainRatio=0.8, parallelism=2, seed=42)
tiempos = []
for _ in range(3):
    inicio = time.perf_counter()
    modelo_tvs = tvs.fit(train)
    tiempos.append(time.perf_counter() - inicio)
mediana = statistics.median(tiempos)
if mediana < 30:
    tramo = "menos de 30 s"
elif mediana < 120:
    tramo = "entre 30 s y 2 min"
elif mediana < 300:
    tramo = "entre 2 y 5 min"
else:
    tramo = "más de 5 min"
print("mediana de 3 pasadas:", tramo)
for params, metrica in sorted(zip(param_grid, modelo_tvs.validationMetrics),
                              key=lambda par: par[1], reverse=True):
    print(f"AUC-PR de validacion={metrica:.4f} | numTrees={params[rf.numTrees]} "
          f"maxDepth={params[rf.maxDepth]}")
