import sys

from pyspark.sql import SparkSession

modo = sys.argv[1] if len(sys.argv) > 1 else "tragar"
spark = SparkSession.builder.appName("brujula-errores").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
try:
    spark.read.csv("no_existe.csv", header=True).count()
except Exception:
    if modo == "propagar":
        raise
    print("ERROR TRAGADO: el programa continúa")
spark.stop()
