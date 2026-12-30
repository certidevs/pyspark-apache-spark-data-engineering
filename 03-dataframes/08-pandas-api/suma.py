import io
from contextlib import redirect_stdout

import pandas as pd
import pyspark.pandas as ps
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("suma").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

a = ps.from_pandas(pd.DataFrame({"clave": [1, 2], "x": [10, 20]}))
b = ps.from_pandas(pd.DataFrame({"clave": [1, 2], "y": [1, 2]}))
resultado = a["x"] + b["y"]
print("Resultado:", resultado.to_pandas().tolist())

buf = io.StringIO()
with redirect_stdout(buf):
    resultado.to_frame().to_spark().explain()
print("Join en el plan:", any("Join" in linea for linea in buf.getvalue().splitlines()))
