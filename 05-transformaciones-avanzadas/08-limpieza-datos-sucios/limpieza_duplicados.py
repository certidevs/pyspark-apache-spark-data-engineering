from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("limpieza-duplicados")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

exp = spark.read.csv("datos/exportacion_pedidos.csv", header=True, sep=";")
filas_entrada = exp.count()
sin_exactos = exp.dropDuplicates().count()
pedidos_unicos = exp.select("`Nº Pedido`").distinct().count()
solo_pedido = exp.dropDuplicates(["Nº Pedido"]).count()
por_clave = exp.dropDuplicates(["Nº Pedido", "Producto"]).count()

print(f"Filas entrada:                {filas_entrada}")
print(f"Sin repetidas exactas:        {sin_exactos}")
print(f"Exactas eliminadas:           {filas_entrada - sin_exactos}")
print(f"Pedidos distintos:            {pedidos_unicos}")
print(f"Fallo dropDuplicates(pedido): {solo_pedido} ({sin_exactos - solo_pedido} perdidas)")
print(f"Por clave (pedido, producto): {por_clave}")
spark.stop()
