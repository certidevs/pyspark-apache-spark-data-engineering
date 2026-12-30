from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("plan-brujula")
    .master("local[4]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "pedido_id INT, fecha DATE, ciudad STRING, canal STRING, "
    "categoria STRING, producto STRING, unidades INT, "
    "precio DECIMAL(10,2), descuento DECIMAL(4,2), importe DECIMAL(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=esquema)
resumen = (
    ventas.filter(F.col("canal") != "Tienda")
    .groupBy("canal")
    .agg(F.sum("importe").alias("total"))
)
resumen.explain(mode="formatted")

spark.sparkContext.setCheckpointDir("salida/checkpoints")
guardado = resumen.checkpoint()
guardado.explain()
spark.stop()
