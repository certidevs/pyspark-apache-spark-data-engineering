from pyspark.sql import functions as F

from sesgo_comun import por_particion, sesion, tablas

SALES = 8

spark = sesion("sesgo-salting")
facturas, clientes = tablas(spark)

# La sal reparte las filas de un mismo cliente en varios grupos
saladas = facturas.withColumn("sal", F.col("id") % SALES)
# Cada cliente se copia una vez por cada sal
sales = F.explode(F.sequence(F.lit(0), F.lit(SALES - 1)))
copias = clientes.withColumn("sal", sales)

cruce = saladas.join(copias, ["cliente_id", "sal"])
por_particion(cruce)
print("Filas con salting:", cruce.count())

una_copia = clientes.withColumn("sal", F.lit(0))
mal = saladas.join(una_copia, ["cliente_id", "sal"])
print("Filas salando solo la tabla grande:", mal.count())
spark.stop()
