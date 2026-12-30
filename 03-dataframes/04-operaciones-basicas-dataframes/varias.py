from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("varias").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

lineas = spark.read.schema(
    "linea_id int, pedido_id int, producto_id int, unidades int,"
    " precio decimal(10,2), descuento decimal(10,2)"
).option("header", True).csv("datos/lineas_pedido.csv")

resultados = lineas.withColumns(
    {
        "doble": F.col("unidades") * 2,
        "etiqueta": F.concat(
            F.col("pedido_id").cast("string"),
            F.lit("-"),
            F.col("linea_id").cast("string"),
        ),
    }
)
resultados = resultados.withColumnsRenamed({"unidades": "uds", "precio": "precio_eur"})
resultados.select("etiqueta", "uds", "precio_eur", "doble").show(3)
print("Añadidas:", "etiqueta, doble")
print("Renombradas:", "uds, precio_eur")
