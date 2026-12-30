from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sin-esquema")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

pedidos = [
    (50001, "Web", 46.5),
    (50002, "App", 19.99),
    (50003, "Tienda", 129.90),
]

sin_esquema = spark.createDataFrame(pedidos, ["pedido_id", "canal", "importe"])
sin_esquema.printSchema()
sin_esquema.show()
