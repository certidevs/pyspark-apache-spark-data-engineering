import time

from pyspark.sql import functions as F

from sesgo_comun import sesion, tablas

SALES = 8
UMBRAL = "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"

spark = sesion("sesgo-variantes")
facturas, clientes = tablas(spark)
saladas = facturas.withColumn("sal", F.col("id") % SALES)
sales = F.explode(F.sequence(F.lit(0), F.lit(SALES - 1)))
copias = clientes.withColumn("sal", sales)


def medir(nombre, cruce):
    # Cuatro huellas encadenadas, para que pese el reparto de las filas
    huella = F.col("referencia")
    for _ in range(4):
        huella = F.sha2(huella, 512)
    tiempos = []
    for _ in range(4):
        resumen = cruce().agg(F.count("*").alias("filas"), F.max(huella))
        inicio = time.perf_counter()
        filas = resumen.first().filas
        tiempos.append(time.perf_counter() - inicio)
    print(f"{nombre:<12} {min(tiempos[1:]):.2f} s  {filas} filas")


medir("sin arreglo", lambda: facturas.join(clientes, "cliente_id"))
spark.conf.set(UMBRAL, "10MB")
medir("AQE a 10 MB", lambda: facturas.join(clientes, "cliente_id"))
spark.conf.set(UMBRAL, "256MB")
medir("salting", lambda: saladas.join(copias, ["cliente_id", "sal"]))
medir("broadcast", lambda: facturas.join(F.broadcast(clientes), "cliente_id"))
spark.stop()
