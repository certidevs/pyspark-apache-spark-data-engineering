from decimal import Decimal

import pandas as pd
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("desde-pandas")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

tabla = pd.DataFrame(
    {
        "pedido_id": [50001, 50002, 50003],
        "importe": [Decimal("46.50"), Decimal("19.99"), Decimal("129.90")],
    }
)
print("En pandas:")
print(tabla.dtypes)

df = spark.createDataFrame(tabla)
print("En Spark:")
df.printSchema()
print(df.toPandas())
