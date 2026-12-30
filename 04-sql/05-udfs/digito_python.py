import pandas as pd
import pyarrow as pa
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import BooleanType

spark = (
    SparkSession.builder.appName("digito-python")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def codigo_valido(codigo: str) -> bool:
    _, numero, control = codigo.split("-")
    suma = sum(int(c) for c in numero)
    return (suma * 3 + len(numero)) % 10 == int(control)


@F.udf(returnType=BooleanType())
def valido(codigo):
    return codigo_valido(codigo)


@F.pandas_udf(returnType=BooleanType())
def valido_pandas(codigos: pd.Series) -> pd.Series:
    return codigos.map(codigo_valido)


@F.arrow_udf(returnType=BooleanType())
def valido_arrow(codigos: pa.Array) -> pa.Array:
    return pa.array([codigo_valido(c) for c in codigos.to_pylist()])


etiquetas = spark.read.parquet("salida/etiquetas")
for funcion in (valido, valido_pandas, valido_arrow):
    validas = etiquetas.filter(funcion("codigo"))
    print(funcion.__name__, validas.count())
    validas.explain()
spark.stop()
