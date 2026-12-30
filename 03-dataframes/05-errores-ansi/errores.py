import re
import traceback

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("errores").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
base = spark.createDataFrame([(1,)], "x int")
casos = [
    ("cast", F.lit("dos").cast("int"), "dos"),
    ("división", F.lit(1) / F.lit(0), "0"),
    ("array", F.array(F.lit(10), F.lit(20))[5], "índice 5"),
]

for nombre, expresion, valor in casos:
    try:
        base.select(expresion.alias("resultado")).collect()
    except Exception as error:
        mensaje = str(error)
        codigo = getattr(error, "getErrorClass", lambda: None)()
        if not codigo:
            encontrado = re.search(r"\[([A-Z][A-Z0-9_]+)\]", mensaje)
            codigo = encontrado.group(1) if encontrado else "sin código"
        linea = next(
            (f.lineno for f in reversed(traceback.extract_tb(error.__traceback__))
             if f.filename == __file__),
            "no disponible",
        )
        print(f"{nombre}: {type(error).__name__} [{codigo}]")
        print(f"Valor: {valor}. Línea Python: {linea}")
