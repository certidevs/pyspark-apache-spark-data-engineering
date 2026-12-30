from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("ventas-brujula-error")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv("datos/ventas.csv", header=True)
ventas.select("imprte")
spark.stop()
