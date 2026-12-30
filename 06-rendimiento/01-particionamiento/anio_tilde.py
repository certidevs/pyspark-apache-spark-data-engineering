from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("anio-tilde")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

spark.sql("SELECT * FROM parquet.`tablas/ventas_por_mes` WHERE año = 2025")
spark.stop()
