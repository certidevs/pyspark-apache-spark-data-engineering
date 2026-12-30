from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from xgboost.spark import SparkXGBClassifier

spark = SparkSession.builder.appName("xgboost_spark").getOrCreate()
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
prep = Pipeline(stages=[
    StringIndexer(inputCol="canal_hab", outputCol="canal_idx", handleInvalid="keep"),
    VectorAssembler(
        inputCols=["dias_desde_ultima", "n_pedidos", "gasto", "canal_idx"],
        outputCol="features"),
])
clientes_con_validacion = clientes.withColumn("es_validacion", F.rand(seed=42) >= 0.8)
train_sin_preparar = clientes_con_validacion.filter(~F.col("es_validacion"))
preparador = prep.fit(train_sin_preparar)
todo = preparador.transform(clientes_con_validacion).cache()
train = todo.filter(~F.col("es_validacion"))
validacion = todo.filter(F.col("es_validacion"))
print("entrenamiento:", train.count(), "validación:", validacion.count())

# Sin validation_indicator_col, el early stopping no tiene datos de validación.
try:
    SparkXGBClassifier(label_col="volvio", features_col="features", num_round=30,
                       num_workers=2, early_stopping_rounds=5,
                       eval_metric="auc").fit(train)
    print("sin error inesperado")
except Exception as error:
    print("error:", type(error).__name__, str(error)[:100])

# Con la columna booleana, el early stopping comprueba la validación.
modelo = SparkXGBClassifier(label_col="volvio", features_col="features",
                            num_round=30, num_workers=2,
                            early_stopping_rounds=5,
                            validation_indicator_col="es_validacion",
                            eval_metric="auc").fit(todo)
print("AUC en validación:",
      round(BinaryClassificationEvaluator(
          labelCol="volvio", metricName="areaUnderROC").evaluate(
              modelo.transform(validacion)), 4))
