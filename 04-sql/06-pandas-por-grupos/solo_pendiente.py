import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("solo-pendiente")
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


@F.pandas_udf("double")
def pendiente_pandas(mes: pd.Series, importe: pd.Series) -> float:
    return np.polyfit(mes - mes.min(), importe, 1)[0]


meses = mensual.withColumn(
    "n_mes", F.year("mes") * 12 + F.month("mes")
).groupBy("producto")
con_pandas = meses.agg(
    F.round(pendiente_pandas("n_mes", "importe"), 2).alias("pandas_udf")
)
nativa = meses.agg(
    F.round(F.regr_slope("importe", "n_mes"), 2).alias("regr_slope")
)
con_pandas.join(nativa, "producto").orderBy(
    F.desc("regr_slope")
).show(3, False)
spark.stop()
