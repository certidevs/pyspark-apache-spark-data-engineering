import time

import pandas as pd
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("brujula-velocidad")
    .master("local[4]")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
pesos = spark.range(10_000_000, numPartitions=4).select(
    (F.col("id") % 100_000 / 1000).alias("kg")
).cache()
pesos.count()


@F.udf("double")
def libras_udf(kg):
    return kg * 2.20462


@F.pandas_udf("double")
def libras_pandas(kg: pd.Series) -> pd.Series:
    return kg * 2.20462


versiones = {
    "columna nativa": F.col("kg") * 2.20462,
    "pandas_udf": libras_pandas("kg"),
    "udf": libras_udf("kg"),
}
for nombre, columna in versiones.items():
    tiempos = []
    for _ in range(5):
        inicio = time.perf_counter()
        suma = pesos.select(F.sum(columna)).collect()[0][0]
        tiempos.append(time.perf_counter() - inicio)
    print(f"{nombre:15} {min(tiempos):.2f} s  suma={suma:,.0f}")

pesos.select(F.col("kg") * 2.20462).explain()
pesos.select(libras_udf("kg")).explain()
spark.stop()
