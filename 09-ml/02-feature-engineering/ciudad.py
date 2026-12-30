from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StringIndexer, TargetEncoder

spark = SparkSession.builder.appName("ciudad").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "Europe/Madrid")

ventas = spark.read.schema(
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
).option("header", True).csv("datos/ventas.csv")
pedidos = spark.read.schema(
    "pedido_id int, cliente_id int, fecha timestamp, canal string, estado string"
).option("header", True).csv("datos/pedidos.csv")

CORTE = "2025-01-01"
ped_cliente = pedidos.select("pedido_id", "cliente_id")
historial = ventas.filter(F.col("fecha") < CORTE).join(ped_cliente, "pedido_id")
ciudad_hab = (historial.select("cliente_id", "pedido_id", "ciudad").distinct()
             .groupBy("cliente_id")
             .agg(F.mode("ciudad", deterministic=True).alias("ciudad_hab")))
futuro = (
    ventas.filter((F.col("fecha") >= CORTE) & (F.col("fecha") < "2025-04-01"))
    .join(ped_cliente, "pedido_id")
)
clientes = (
    ciudad_hab.join(futuro.select("cliente_id").distinct().withColumn("volvio", F.lit(1.0)),
                    "cliente_id", "left")
    .fillna({"volvio": 0.0})
)
train, test = clientes.randomSplit([0.8, 0.2], seed=42)

one_hot = Pipeline(stages=[
    StringIndexer(inputCol="ciudad_hab", outputCol="ciudad_idx"),
    OneHotEncoder(inputCol="ciudad_idx", outputCol="ciudad_oh"),
])
modelo_oh = one_hot.fit(train)
print("ciudades:", len(modelo_oh.stages[0].labels))
print("one-hot de una fila:", modelo_oh.transform(test.limit(1))
      .select("ciudad_hab", "ciudad_oh").collect()[0])

target = Pipeline(stages=[
    StringIndexer(inputCol="ciudad_hab", outputCol="ciudad_idx"),
    TargetEncoder(inputCol="ciudad_idx", outputCol="ciudad_te",
                  labelCol="volvio", targetType="binary"),
])
modelo_te = target.fit(train)
print("target encoding de tres filas:")
modelo_te.transform(test.limit(3)).select("cliente_id", "ciudad_hab", "ciudad_te", "volvio").show()
