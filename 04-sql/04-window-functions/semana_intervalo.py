from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder.appName("semana-intervalo")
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
diario = ventas.groupBy("fecha", "canal").agg(
    F.sum("importe").cast("decimal(10,2)").alias("importe")
)

dias = Window.partitionBy("canal").orderBy(F.unix_date("fecha"))
con_dias = diario.withColumn(
    "semana", F.sum("importe").over(dias.rangeBetween(-6, 0))
    .cast("decimal(10,2)"),
).select("fecha", "canal", "semana")

con_sql = spark.sql(
    """
    WITH diario AS (
        SELECT fecha, canal, SUM(importe) AS importe
        FROM ventas
        GROUP BY fecha, canal
    )
    SELECT fecha, canal, CAST(SUM(importe) OVER (
        PARTITION BY canal ORDER BY fecha
        RANGE BETWEEN INTERVAL 6 DAYS PRECEDING AND CURRENT ROW
    ) AS DECIMAL(10,2)) AS semana
    FROM diario
    """
)
orden = ["fecha", "canal"]
print("Coincide con unix_date:",
      con_sql.orderBy(orden).collect() == con_dias.orderBy(orden).collect())
con_sql.filter((F.col("canal") == "Web") & (F.col("fecha") <= "2024-01-10")
               ).show()
spark.stop()
