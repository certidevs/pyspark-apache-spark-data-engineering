import numpy as np
import pandas as pd
from pyspark.errors import PythonException
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("fallos-pandas")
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


def sin_clave(df):
    return tendencia(df).drop(columns="producto")


def probar(nombre, tabla, claves, funcion, schema):
    try:
        tabla.groupBy(*claves).applyInPandas(funcion, schema=schema).count()
    except PythonException as error:
        motivo = [
            linea for linea in str(error).splitlines()
            if linea.startswith(("pyspark.errors", "numpy.linalg"))
        ][-1]
        print(f"{nombre}:")
        print(motivo.split(': ', 1)[1], end="\n\n")


por_ciudad = ventas.groupBy(
    "producto", "ciudad", F.date_trunc("month", "fecha").alias("mes")
).agg(F.sum("importe").cast("double").alias("importe"))

probar("Esquema distinto", mensual, ["producto"], tendencia,
       esquema.replace("pendiente double", "pendiente string"))
probar("Grupo de un mes", por_ciudad, ["producto", "ciudad"],
       tendencia, esquema)
probar("Clave olvidada", mensual, ["producto"], sin_clave, esquema)
spark.stop()
