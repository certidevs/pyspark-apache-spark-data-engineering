from decimal import Decimal

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("con-esquema")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

pedidos = [
    (50001, "Web", Decimal("46.50")),
    (50002, "App", Decimal("19.99")),
    (50003, "Tienda", Decimal("129.90")),
]

esquema = "pedido_id int, canal string, importe decimal(10,2)"
con_esquema = spark.createDataFrame(pedidos, esquema)
con_esquema.printSchema()
con_esquema.show()
