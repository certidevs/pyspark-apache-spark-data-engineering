from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import CountVectorizer, IDF

spark = SparkSession.builder.appName("texto").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

productos = spark.read.schema(
    "producto_id int, producto string, categoria string, precio decimal(10,2), coste decimal(10,2)"
).option("header", True).csv("datos/productos.csv")
productos = productos.withColumn("palabras", F.split(F.lower("producto"), " "))

vectorizador = CountVectorizer(inputCol="palabras", outputCol="conteos")
modelo_cv = vectorizador.fit(productos)
print("palabras del vocabulario:", len(modelo_cv.vocabulary))
print("primeras:", modelo_cv.vocabulary[:8])

conteos = modelo_cv.transform(productos)
idf = IDF(inputCol="conteos", outputCol="tfidf").fit(conteos)
fila = idf.transform(conteos).filter(F.col("producto") == "Botas Aneto").first()
vector = fila.tfidf
print("Botas Aneto ->", [(modelo_cv.vocabulary[i], round(float(x), 3))
                           for i, x in zip(vector.indices, vector.values)])
