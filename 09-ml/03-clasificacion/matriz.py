import re
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler

spark = SparkSession.builder.appName("matriz").getOrCreate()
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
    .withColumn("etiqueta3", F.when(F.col("gasto") > 2000, 2.0).otherwise(F.col("volvio")))
)
train, test = clientes.randomSplit([0.8, 0.2], seed=42)

def pipeline(modelo, label="volvio"):
    return Pipeline(stages=[
        StringIndexer(inputCol="canal_hab", outputCol="canal_idx"),
        VectorAssembler(
            inputCols=["dias_desde_ultima", "n_pedidos", "gasto", "canal_idx"],
            outputCol="features"),
        StandardScaler(inputCol="features", outputCol="features_escaladas",
                       withMean=True, withStd=True),
        modelo,
    ])

pred = pipeline(LogisticRegression(labelCol="volvio", featuresCol="features_escaladas",
                                   maxIter=100)).fit(train).transform(test)
print("matriz de confusion (volvio, prediction):")
pred.groupBy("volvio", "prediction").count().orderBy("volvio", "prediction").show()

try:
    pipeline(GBTClassifier(labelCol="etiqueta3", featuresCol="features_escaladas", maxIter=5),
             label="etiqueta3").fit(train)
except Exception as error:
    mensaje = re.search(r"Labels MUST be in \{0, 1\}, but got [0-9.]+", str(error))
    print("GBT con 3 clases:", mensaje.group(0) if mensaje else "sin mensaje")
