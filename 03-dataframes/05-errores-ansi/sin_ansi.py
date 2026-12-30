from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("sin-ansi").config(
    "spark.sql.ansi.enabled", "false"
).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
filas = [("1", 1), ("dos", 2), ("3", 3)]
datos = spark.createDataFrame(filas, "unidades string, unidades_esperadas int")
convertidas = datos.withColumn("uds", F.col("unidades").cast("int"))
resultado = convertidas.agg(
    F.sum("unidades_esperadas").alias("esperado"),
    F.sum("uds").alias("convertido"),
    F.count(F.when(F.col("uds").isNull(), True)).alias("nulos"),
).first()
print("Total esperado:", resultado.esperado)
print("Total tras cast:", resultado.convertido)
print("Filas perdidas:", resultado.nulos)
