from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from limpieza import limpiar_exportacion

spark = (
    SparkSession.builder.appName("limpieza-brujula")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exportacion = spark.read.csv(
    "datos/exportacion_pedidos.csv", header=True, sep=";"
)
productos = spark.read.csv(
    "datos/productos.csv",
    header=True,
    schema=(
        "producto_id int, producto string, categoria_cat string, "
        "precio decimal(10,2), coste decimal(10,2)"
    ),
)
print(f"Filas entrada: {exportacion.count()}")
print(
    "Filas sin ciudad entrada: "
    f"{exportacion.filter(F.col('Ciudad').isNull()).count()}"
)
limpiadas = limpiar_exportacion(exportacion, productos)
validas = limpiadas.filter(F.col("motivo").isNull())
apartadas = limpiadas.filter(F.col("motivo").isNotNull())

print(f"Líneas únicas: {limpiadas.count()}")
print(f"Pedidos distintos: {limpiadas.select('pedido_id').distinct().count()}")
print(
    "Filas sin ciudad únicas: "
    f"{limpiadas.filter(F.col('ciudad').isNull()).count()}"
)
print(f"Válidas: {validas.count()}")
print(f"Apartadas: {apartadas.count()}")
print(
    f"Válidas sin ciudad: "
    f"{validas.filter(F.col('ciudad').isNull()).count()}"
)
print(f"Importe válido: {validas.agg(F.sum('importe')).first()[0]}")
apartadas.select("pedido_id", "unidades_raw", "motivo").orderBy("pedido_id").show(
    truncate=False
)
spark.stop()
