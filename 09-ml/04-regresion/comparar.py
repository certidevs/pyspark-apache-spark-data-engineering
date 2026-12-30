from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler

spark = SparkSession.builder.appName("comparar").getOrCreate()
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
gasto_futuro = futuro.groupBy("cliente_id").agg(
    F.sum("importe").alias("gasto_futuro"))
clientes = (
    feats.join(gasto_futuro, "cliente_id", "left").fillna({"gasto_futuro": 0.0})
)
train, test = clientes.randomSplit([0.8, 0.2], seed=42)

def pipeline(modelo):
    return Pipeline(stages=[
        StringIndexer(inputCol="canal_hab", outputCol="canal_idx"),
        VectorAssembler(
            inputCols=["dias_desde_ultima", "n_pedidos", "gasto", "canal_idx"],
            outputCol="features"),
        StandardScaler(inputCol="features", outputCol="features_escaladas",
                       withMean=True, withStd=True),
        modelo,
    ])

rmse = RegressionEvaluator(labelCol="gasto_futuro", predictionCol="prediction", metricName="rmse")
mae = RegressionEvaluator(labelCol="gasto_futuro", predictionCol="prediction", metricName="mae")

def evaluar(modelo, nombre):
    pred = pipeline(modelo).fit(train).transform(test)
    print(nombre, "RMSE:", round(rmse.evaluate(pred), 2), "MAE:", round(mae.evaluate(pred), 2))

evaluar(LinearRegression(labelCol="gasto_futuro", featuresCol="features_escaladas", maxIter=100),
        "lineal:")
evaluar(RandomForestRegressor(labelCol="gasto_futuro", featuresCol="features_escaladas",
                              numTrees=100, seed=42), "bosque:")

media = train.agg(F.mean("gasto_futuro")).first()[0]
print("referencia (media):", "RMSE:", round(rmse.evaluate(
    test.withColumn("prediction", F.lit(media).cast("double"))), 2),
    "MAE:", round(mae.evaluate(
        test.withColumn("prediction", F.lit(media).cast("double"))), 2))
print("referencia (gasto anterior):", "RMSE:", round(rmse.evaluate(
    test.withColumn("prediction", F.col("gasto").cast("double"))), 2),
    "MAE:", round(mae.evaluate(
        test.withColumn("prediction", F.col("gasto").cast("double"))), 2))
