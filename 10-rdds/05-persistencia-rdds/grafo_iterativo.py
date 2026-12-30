from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("grafo-iterativo")
    .master("local[4]")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
grafo = sc.parallelize([("A", ["B", "C"]), ("B", ["C"]), ("C", ["A"])]).cache()
rangos = grafo.mapValues(lambda _: 1.0)
grafo.count()

for _ in range(5):
    contribs = grafo.join(rangos).flatMap(
        lambda kv: [(destino, kv[1][1] / len(kv[1][0])) for destino in kv[1][0]]
    )
    rangos = contribs.reduceByKey(lambda a, b: a + b).mapValues(
        lambda s: 0.15 + 0.85 * s
    )

grafo.unpersist()
spark.stop()
