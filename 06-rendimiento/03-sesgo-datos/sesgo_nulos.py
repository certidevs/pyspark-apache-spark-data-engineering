from pyspark.sql import functions as F

from sesgo_comun import por_particion, sesion, tablas

spark = sesion("sesgo-nulos")
facturas, clientes = tablas(spark)

# La mitad de las ventas de mostrador llega sin cliente
mostrador = facturas.withColumn(
    "cliente_id",
    F.when(F.col("id") % 2 == 0, F.lit(None)).otherwise(F.col("id") % 200),
)
print("left join con los nulos dentro:")
por_particion(mostrador.join(clientes, "cliente_id", "left"))

con_cliente = mostrador.filter(F.col("cliente_id").isNotNull())
sin_cliente = mostrador.filter(F.col("cliente_id").isNull())
cruce = con_cliente.join(clientes, "cliente_id", "left")
print("left join solo con las filas que tienen cliente:")
por_particion(cruce)

todo = cruce.unionByName(sin_cliente, allowMissingColumns=True)
print("Filas al volver a unirlas:", todo.count())
spark.stop()
