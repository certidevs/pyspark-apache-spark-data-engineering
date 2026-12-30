import statistics

from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler

spark = SparkSession.builder.appName("pliegues").getOrCreate()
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

# Pliegues fijos por cliente: el mismo cliente siempre cae en el mismo pliegue.
con_pliegues = train.withColumn("pliegue", F.pmod(F.hash("cliente_id"), 5))
evaluador = BinaryClassificationEvaluator(
    labelCol="volvio", rawPredictionCol="rawPrediction", metricName="areaUnderPR")

def medir(modelo, nombre):
    valores = []
    for pliegue in range(5):
        entrada = con_pliegues.filter(F.col("pliegue") != pliegue)
        salida = con_pliegues.filter(F.col("pliegue") == pliegue)
        valores.append(evaluador.evaluate(pipeline_lr(modelo).fit(entrada)
                                          .transform(salida)))
    print(nombre, "AUC-PR por pliegue:", [round(v, 4) for v in valores])
    print(nombre, "media:", round(statistics.mean(valores), 4),
          "desviacion tipica:", round(statistics.pstdev(valores), 4))
    return statistics.mean(valores)

lr = LogisticRegression(labelCol="volvio", featuresCol="features_escaladas",
                        maxIter=20)
rf = RandomForestClassifier(labelCol="volvio", featuresCol="features_escaladas",
                            numTrees=10, maxDepth=3, seed=42)
media_lr = medir(lr, "logistica:")
media_rf = medir(rf, "bosque:")
print("diferencia de medias:", round(abs(media_lr - media_rf), 4))
