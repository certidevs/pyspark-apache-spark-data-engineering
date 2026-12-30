import time

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("coste-udf")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")



@F.udf(returnType="double")
def con_iva(x):
    return x * 1.21


@F.pandas_udf(returnType="double")
def con_iva_pandas(x: pd.Series) -> pd.Series:
    return x * 1.21


@F.arrow_udf(returnType="double")
def con_iva_arrow(x: pa.Array) -> pa.Array:
    return pc.multiply(x, 1.21)


numeros = spark.range(20_000_000)
formas = {
    "nativa": F.col("id") * F.lit(1.21),
    "pandas_udf": con_iva_pandas("id"),
    "arrow_udf": con_iva_arrow("id"),
    "udf": con_iva("id"),
}
for nombre, columna in formas.items():
    consulta = numeros.select(columna.alias("total"))
    tiempos = []
    for _ in range(6):
        inicio = time.perf_counter()
        consulta.write.format("noop").mode("overwrite").save()
        tiempos.append(time.perf_counter() - inicio)
    print(f"{nombre:<11}{min(tiempos[1:]):.2f} s")
spark.stop()
