from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("udf-nulo")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


df = spark.createDataFrame([(None,), ("Madrid",), ("Web",)], "texto string")


@F.udf(returnType="int")
def longitud(texto):
    return len(texto)


df.withColumn("n", longitud("texto")).show()
spark.stop()
