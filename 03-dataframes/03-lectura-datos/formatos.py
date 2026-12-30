from pathlib import Path

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("formatos").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
contenido = '{"canal":"Web","importe":12.50}\n{"canal":"App","importe":19.99}\n'
Path("datos/muestra.jsonl").write_text(contenido, encoding="utf-8")
eventos = spark.read.json("datos/muestra.jsonl")
print("JSON:", eventos.count())

ventas = spark.read.option("header", True).option("inferSchema", True).csv(
    "datos/ventas.csv"
)
ventas.write.mode("overwrite").orc("salida/ventas.orc")
print("ORC:", spark.read.orc("salida/ventas.orc").count())

Path("datos/muestra.xml").write_text(
    "<pedidos><pedido><id>1</id></pedido><pedido><id>2</id></pedido></pedidos>",
    encoding="utf-8",
)
xml = spark.read.format("xml").option("rowTag", "pedido").load("datos/muestra.xml")
print("XML:", xml.count(), "filas, rowTag: pedido")
