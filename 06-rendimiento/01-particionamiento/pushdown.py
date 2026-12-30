from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("pushdown")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("tablas/ventas_por_mes").filter(
    (F.col("anio") == 2025) & (F.col("mes") == 1) & (F.col("canal") == "Web")
)
print(f"Web en enero de 2025: {df.count()} lineas")
df.explain("formatted")
spark.stop()
