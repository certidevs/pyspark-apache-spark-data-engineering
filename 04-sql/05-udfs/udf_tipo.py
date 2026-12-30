from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("udf-tipo")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


df = spark.createDataFrame([(1,), (2,)], "x int")


@F.udf(returnType="int")
def con_arrow(x):
    return "5"


@F.udf(returnType="int", useArrow=False)
def sin_arrow(x):
    return "5"


print("con Arrow:")
df.withColumn("y", con_arrow("x")).show()
print("sin Arrow:")
df.withColumn("y", sin_arrow("x")).show()
spark.stop()
