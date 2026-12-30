from pyspark.sql import functions as F

from sesgo_comun import por_particion, sesion, tablas

spark = sesion("sesgo")
facturas, clientes = tablas(spark)
cruce = facturas.join(clientes, "cliente_id")

print("Filas que recibe cada partición del join:")
por_particion(cruce)

# Una huella por factura, para que cada fila cueste trabajo
huella = F.sha2("referencia", 512)
spark.sparkContext.setJobDescription("join con huella")
cruce.agg(F.count("*").alias("facturas"), F.max(huella).alias("huella")).show()
input("Mira las etapas en http://localhost:4040 y pulsa Intro para terminar")
spark.stop()
