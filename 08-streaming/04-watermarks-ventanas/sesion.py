from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("sesion")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "evento_id STRING, pedido_id INT, fecha TIMESTAMP, "
    "canal STRING, total DECIMAL(10,2)"
)
avisos = (
    spark.readStream.schema(esquema)
    .option("maxFilesPerTrigger", 1)
    .json("datos/flujo/pedidos")
)

sesiones = (
    avisos.withWatermark("fecha", "16 hours")
    .groupBy(F.session_window("fecha", "1 hour"), "canal")
    .agg(F.count("*").alias("avisos"))
    .select(
        F.col("session_window.start").alias("inicio"),
        F.col("session_window.end").alias("fin"),
        "canal",
        "avisos",
    )
)

ruta = "salida/sesion"
consulta = (
    sesiones.writeStream.outputMode("append")
    .format("parquet")
    .option("path", ruta)
    .option("checkpointLocation", "checkpoint/sesion")
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

tabla = spark.read.parquet(ruta).orderBy("inicio", "canal")
tabla.filter(F.col("canal") == "Tienda").show(truncate=False)
