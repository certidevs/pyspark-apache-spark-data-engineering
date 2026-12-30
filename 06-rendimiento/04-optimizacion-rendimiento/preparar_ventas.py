from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("preparar-ventas")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.range(3_000_000).withColumns(
    {
        "canal": F.col("id") % 3,
        "categoria": F.col("id") % 12,
        "dia": F.col("id") % 730,
        "importe": F.col("id") % 1000,
        "descripcion": F.concat(
            F.lit("producto-"), F.col("id").cast("string"),
            F.lit("-"), F.lit("material de montana para la tienda brujula"),
        ),
        "ciudad": F.concat(F.lit("ciudad-"), (F.col("id") % 40).cast("string")),
    }
)
ventas.write.mode("overwrite").parquet("tablas/ventas_3m")
print("Escritas:", ventas.count())
spark.stop()
