import pickle

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sklearn.linear_model import LogisticRegression

spark = SparkSession.builder.appName("por_categoria").getOrCreate()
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

# Un modelo por canal habitual, entrenado en pandas sobre el entrenamiento.
for canal in ("Web", "App", "Tienda"):
    datos_canal = train.filter(F.col("canal_hab") == canal).select(
        "dias_desde_ultima", "n_pedidos", F.col("gasto").cast("double").alias("gasto"),
        "volvio").toPandas()
    modelo = LogisticRegression(max_iter=200).fit(
        datos_canal.drop(columns=["volvio"]), datos_canal["volvio"])
    with open(f"modelo_{canal}.pkl", "wb") as f:
        pickle.dump(modelo, f)
    print(canal, "clientes de entrenamiento:", len(datos_canal))

MODELOS = {}

def cargar(canal):
    if canal not in MODELOS:
        with open(f"modelo_{canal}.pkl", "rb") as f:
            MODELOS[canal] = pickle.load(f)
    return MODELOS[canal]

def predecir_grupo(grupo):
    modelo = cargar(grupo["canal_hab"].iloc[0])
    probs = modelo.predict_proba(
        grupo[["dias_desde_ultima", "n_pedidos", "gasto"]])[:, 1]
    return pd.DataFrame({"cliente_id": grupo["cliente_id"],
                         "canal_hab": grupo["canal_hab"], "prob_volver": probs})

para_predecir = test.withColumn("gasto", F.col("gasto").cast("double"))
resultado = para_predecir.groupby("canal_hab").applyInPandas(
    predecir_grupo, schema="cliente_id int, canal_hab string, prob_volver double")
resultado.groupBy("canal_hab").agg(
    F.round(F.mean("prob_volver"), 4).alias("prob_media"),
    F.count("*").alias("n")).orderBy("canal_hab").show()
print("con prob > 0.5, por canal:")
resultado.filter(F.col("prob_volver") > 0.5).groupBy("canal_hab").count() \
    .orderBy("canal_hab").show()
