import pandas as pd
import pyspark.pandas as ps
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("division").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

datos = ps.from_pandas(pd.DataFrame({"a": [1, 2], "b": [0, 2]}))
print(datos.assign(cociente=lambda d: d["a"] / d["b"]).to_pandas())
