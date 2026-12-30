from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("broadcast-no-cabe")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
# Sin el registro de Java, que aquí ocuparía cientos de líneas
spark.sparkContext.setLogLevel("OFF")

pedidos = spark.range(100).withColumn("producto_id", F.col("id") % 36 + 101)
enorme = spark.range(20_000_000).select(
    (F.col("id") % 36 + 101).alias("producto_id"),
    F.sha2(F.col("id").cast("string"), 256).alias("etiqueta"),
)
try:
    pedidos.join(F.broadcast(enorme), "producto_id").count()
except Py4JJavaError as error:
    print(error.java_exception.getMessage())
spark.stop()
