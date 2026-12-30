from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("crear-rdds")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

canales = sc.parallelize(["Web", "App", "Tienda", "Web", "App", "Web"], numSlices=3)
reparto = canales.mapPartitionsWithIndex(lambda i, it: [(i, list(it))]).collect()
texto_reparto = " | ".join(f"{i}: {','.join(valores)}" for i, valores in reparto)
print("parallelize particiones:", canales.getNumPartitions(), "reparto:", texto_reparto)

lineas = sc.textFile("datos/pedidos.csv", minPartitions=4)
print("textFile lineas:", lineas.count(), "particiones:", lineas.getNumPartitions())

ruta, contenido = sc.binaryFiles("datos/productos.csv").first()
print("binaryFiles:", ruta.split("/")[-1], len(contenido), type(contenido).__name__)

df = spark.read.csv("datos/pedidos.csv", header=True)
primera = df.rdd.first()
print("df.rdd tipo:", type(primera).__name__)
print("df.rdd fila:", primera)
print("canal:", primera["canal"], "|", primera.canal)
spark.stop()
