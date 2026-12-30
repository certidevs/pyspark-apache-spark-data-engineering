from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("tabla")
    .config("spark.jars.packages", "io.delta:delta-spark_4.3_2.13:4.5.0")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = spark.readStream.schema(esquema).json("llegada/pedidos")

consulta = (
    avisos.writeStream.format("delta")
    .outputMode("append")
    .trigger(availableNow=True)
    .option("checkpointLocation", "checkpoint/avisos")
    .start("tablas/avisos")
)
consulta.awaitTermination()

tabla = spark.read.format("delta").load("tablas/avisos")
print("Filas en la tabla:", tabla.count())
