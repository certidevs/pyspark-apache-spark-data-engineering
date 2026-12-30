from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("fstring")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    "datos/ventas.csv", header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, "
    "categoria string, producto string, unidades int, "
    "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)
ventas.createOrReplaceTempView("ventas")

ciudad = "' OR '1'='1"
spark.sql(f"SELECT count(*) AS n FROM ventas WHERE ciudad = '{ciudad}'").show()

ciudad = "L'Hospitalet"
spark.sql(f"SELECT count(*) AS n FROM ventas WHERE ciudad = '{ciudad}'").show()
spark.stop()
