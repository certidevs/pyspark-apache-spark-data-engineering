from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("inferir").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string,"
    " producto string, unidades int, precio decimal(10,2), descuento decimal(10,2),"
    " importe decimal(10,2)"
)

spark.sparkContext.setJobGroup("infer", "inferSchema", True)
inferidas = spark.read.option("header", True).option("inferSchema", True).csv(
    "datos/ventas.csv"
)
print("inferSchema: filas", inferidas.count())
trabajos_inferidos = spark.sparkContext.statusTracker().getJobIdsForGroup("infer")
print("inferSchema: trabajos", len(trabajos_inferidos))

spark.sparkContext.setJobGroup("esquema", "esquema declarado", True)
declaradas = spark.read.schema(esquema).option("header", True).csv("datos/ventas.csv")
print("Esquema: filas", declaradas.count())
trabajos_declarados = spark.sparkContext.statusTracker().getJobIdsForGroup("esquema")
print("Esquema: trabajos", len(trabajos_declarados))
