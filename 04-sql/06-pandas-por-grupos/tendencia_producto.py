import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("tendencia-producto")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    "datos/ventas.csv", header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, "
    "categoria string, producto string, unidades int, "
    "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)
mensual = ventas.groupBy(
    "producto", F.date_trunc("month", "fecha").alias("mes")
).agg(F.sum("importe").cast("double").alias("importe"))


def tendencia(df):
    mes = df["mes"].dt.year * 12 + df["mes"].dt.month
    pendiente, intercepto = np.polyfit(mes - mes.min(), df["importe"], 1)
    return pd.DataFrame({
        "producto": [df["producto"].iloc[0]],
        "pendiente": [round(pendiente, 2)],
        "intercepto": [round(intercepto, 2)],
        "meses": [len(df)],
    })


esquema = "producto string, pendiente double, intercepto double, meses int"
rectas = mensual.groupBy("producto").applyInPandas(tendencia, schema=esquema)
rectas.orderBy(F.desc("pendiente")).show(5, False)
rectas.orderBy("pendiente").show(3, False)

uno = mensual.filter("producto = 'Mochila Peñalara 20 L'").toPandas()
print("Solo con pandas:")
print(tendencia(uno).to_string(index=False))
spark.stop()
