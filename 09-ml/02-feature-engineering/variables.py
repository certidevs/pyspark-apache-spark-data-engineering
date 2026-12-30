from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import Binarizer, VectorAssembler

spark = SparkSession.builder.appName("variables").getOrCreate()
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
canal_hab = (
    pedidos.filter(F.to_date("fecha") < CORTE)
    .groupBy("cliente_id").agg(F.mode("canal", deterministic=True).alias("canal_hab"))
)
ciudad_hab = (historial.select("cliente_id", "pedido_id", "ciudad").distinct()
             .groupBy("cliente_id")
             .agg(F.mode("ciudad", deterministic=True).alias("ciudad_hab")))
ultima = historial.groupBy("cliente_id").agg(F.max("fecha").alias("ultima_fecha"))
feats = (
    historial.groupBy("cliente_id")
    .agg(F.countDistinct("pedido_id").alias("n_pedidos"),
         F.sum("importe").alias("gasto"))
    .join(ultima, "cliente_id").join(canal_hab, "cliente_id").join(ciudad_hab, "cliente_id")
    .withColumn("dias_desde_ultima", F.datediff(F.lit(CORTE), F.col("ultima_fecha")))
)
feats.describe("dias_desde_ultima", "n_pedidos", "gasto").show()

una = feats.orderBy("cliente_id").limit(1).cache()
fila = una.select("cliente_id", "dias_desde_ultima", "n_pedidos", "gasto", "canal_hab").collect()[0]
print(f"una fila: cliente_id={fila.cliente_id} dias={fila.dias_desde_ultima} "
      f"pedidos={fila.n_pedidos} gasto={fila.gasto} canal={fila.canal_hab}")
assembler = VectorAssembler(
    inputCols=["dias_desde_ultima", "n_pedidos", "gasto"], outputCol="vector")
print("vector:", assembler.transform(una).select("vector").first()[0].toArray())

una_ml = una.withColumn("gasto_ml", F.col("gasto").cast("double"))
binar = Binarizer(threshold=500, inputCol="gasto_ml", outputCol="gasto_alto")
print("binarizado:", binar.transform(una_ml).select("gasto", "gasto_alto").collect()[0])
