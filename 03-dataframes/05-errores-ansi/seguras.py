from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("seguras").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
exportacion = spark.read.option("header", True).option("sep", ";").csv(
    "datos/exportacion_pedidos.csv"
)
segura = exportacion.withColumn("uds", F.expr("try_cast(`Uds.` as int)"))
segura = segura.withColumn("precio", F.expr("try_cast(Precio as decimal(10,2))"))
invalidas = F.col("uds").isNull() | (F.col("uds") < 1) | (F.col("uds") > 20)
print("Filas:", segura.count())
print("Unidades no convertibles:", segura.filter(F.col("uds").isNull()).count())
fuera = F.col("uds").isNotNull() & ((F.col("uds") < 1) | (F.col("uds") > 20))
print("Unidades fuera del rango de 1 a 20:", segura.filter(fuera).count())
print("Filas inválidas en total:", segura.filter(invalidas).count())
pedido = segura.filter(F.col("`Nº Pedido`") == "50237").select("uds").collect()
print("Pedido 50237:", pedido)

prueba = spark.createDataFrame([(10, 0), (10, 2)], "precio int, uds int")
prueba = prueba.withColumn("por_unidad", F.try_divide("precio", "uds"))
print("try_divide con cero:", prueba.select("por_unidad").collect())
print("Divisiones nulas:", prueba.filter(F.col("por_unidad").isNull()).count())
