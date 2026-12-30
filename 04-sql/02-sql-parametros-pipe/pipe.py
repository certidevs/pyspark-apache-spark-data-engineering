from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("pipe")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

pedidos = spark.read.csv(
    "datos/pedidos.csv", header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, "
    "canal string, estado string",
)
pedidos.createOrReplaceTempView("pedidos")
lineas = spark.read.csv(
    "datos/lineas_pedido.csv", header=True,
    schema="linea_id int, pedido_id int, producto_id int, "
    "unidades int, precio decimal(10,2), descuento decimal(4,2)",
)
lineas.createOrReplaceTempView("lineas_pedido")

anidada = spark.sql(
    """
    SELECT mes, importe, rank() OVER (ORDER BY importe DESC) AS puesto
    FROM (
        SELECT mes, CAST(SUM(importe) AS DECIMAL(10,2)) AS importe
        FROM (
            SELECT date_format(fecha, 'yyyy-MM') AS mes,
                   unidades * precio * (1 - descuento) AS importe
            FROM (
                SELECT * FROM pedidos JOIN lineas_pedido USING (pedido_id)
                WHERE estado <> 'Cancelado' AND canal = 'Web'
            )
        )
        GROUP BY mes
    )
    WHERE importe > 25000
    ORDER BY puesto
    """
)

tuberias = spark.sql(
    """
    FROM pedidos
    |> JOIN lineas_pedido USING (pedido_id)
    |> WHERE estado <> 'Cancelado' AND canal = 'Web'
    |> EXTEND date_format(fecha, 'yyyy-MM') AS mes,
              unidades * precio * (1 - descuento) AS importe
    |> AGGREGATE CAST(SUM(importe) AS DECIMAL(10,2)) AS importe GROUP BY mes
    |> WHERE importe > 25000
    |> EXTEND rank() OVER (ORDER BY importe DESC) AS puesto
    |> ORDER BY puesto
    """
)
tuberias.show()
print("Mismo resultado:", anidada.collect() == tuberias.collect())
spark.stop()
