import pickle
import statistics
import time

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from sklearn.linear_model import LogisticRegression

spark = SparkSession.builder.appName("sklearn_udf").getOrCreate()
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
ultima = historial.groupBy("cliente_id").agg(F.max("fecha").alias("ultima_fecha"))
feats = (
    historial.groupBy("cliente_id")
    .agg(F.countDistinct("pedido_id").alias("n_pedidos"),
         F.sum("importe").alias("gasto"))
    .join(ultima, "cliente_id")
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

# Entrenar en pandas, sobre los 441 clientes de entrenamiento.
pandas_train = train.select(
    "dias_desde_ultima", "n_pedidos", F.col("gasto").cast("double").alias("gasto"),
    "volvio").toPandas()
modelo = LogisticRegression(max_iter=200).fit(
    pandas_train.drop(columns=["volvio"]), pandas_train["volvio"])
with open("modelo_sklearn.pkl", "wb") as f:
    pickle.dump(modelo, f)
print("modelo entrenado en pandas y guardado")

MODELO = None

def cargar_modelo():
    global MODELO
    if MODELO is None:
        with open("modelo_sklearn.pkl", "rb") as f:
            MODELO = pickle.load(f)
    return MODELO

@F.pandas_udf("double")
def prob_volver(dias, n_pedidos, gasto):
    modelo = cargar_modelo()
    return pd.Series(modelo.predict_proba(
        np.column_stack([dias, n_pedidos, gasto]))[:, 1])

# Dos millones de filas sinteticas: el modelo ya entrenado puntua a escala.
millones = spark.range(2_000_000).withColumnRenamed("id", "fila") \
    .withColumn("dias_desde_ultima", F.col("fila") % 365) \
    .withColumn("n_pedidos", (F.col("fila") % 30) + 1) \
    .withColumn("gasto", (F.col("fila") % 3000).cast("double"))
resultado = millones.withColumn("prob_volver",
                                prob_volver("dias_desde_ultima", "n_pedidos", "gasto"))
def medir():
    inicio = time.perf_counter()
    resumen = resultado.agg(
        F.mean("prob_volver").alias("media"),
        F.sum(F.when(F.col("prob_volver") > 0.5, 1).otherwise(0)).alias("sobre_umbral"),
    ).first()
    return time.perf_counter() - inicio, resumen

tiempos = []
for _ in range(3):
    duracion, resumen = medir()
    tiempos.append(duracion)
print("probabilidad media:", round(resumen.media, 4))
print("con prob > 0.5:", resumen.sobre_umbral)
mediana = statistics.median(tiempos)
if mediana < 10:
    tramo = "menos de 10 s"
elif mediana < 60:
    tramo = "decenas de segundos"
else:
    tramo = "más de 1 min"
print("mediana de tres pasadas:", tramo)
