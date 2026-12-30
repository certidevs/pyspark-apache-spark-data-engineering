from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("modos").getOrCreate()
spark.sparkContext.setLogLevel("OFF")
Path("datos/muestra.csv").write_text(
    "id,importe\n1,10.0\n2,dos\n3,30.0\n", encoding="utf-8"
)
esquema = "id int, importe decimal(10,2)"

tolerante = spark.read.option("header", True).schema(
    "id int, importe decimal(10,2), _corrupt_record string"
).option("mode", "PERMISSIVE").csv("datos/muestra.csv")
fila_corrupta = tolerante.where("_corrupt_record IS NOT NULL").first()
print("PERMISSIVE:", fila_corrupta)

descartadas = spark.read.option("header", True).schema(esquema).option(
    "mode", "DROPMALFORMED"
).csv("datos/muestra.csv")
print("DROPMALFORMED:", descartadas.collect())

try:
    spark.read.option("header", True).schema(esquema).option(
        "mode", "FAILFAST"
    ).csv("datos/muestra.csv").collect()
except Exception as error:
    print("FAILFAST: lectura detenida", type(error).__name__)
    print("Valor inválido: dos")
