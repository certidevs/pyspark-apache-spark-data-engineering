from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("fechas-error-formato")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
exp.select(F.to_date(F.col("`Fecha `"), "dd/MM/yyyy")).collect()
spark.stop()
