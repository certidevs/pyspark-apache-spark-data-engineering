from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("arrays-indice-error")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

corto = spark.createDataFrame(
    [(1, ["Bastones Veleta", "Mapa plegable Pirineos"])],
    ["id", "productos"],
)
corto.select(F.col("productos")[5].alias("sexto")).show()
spark.stop()
