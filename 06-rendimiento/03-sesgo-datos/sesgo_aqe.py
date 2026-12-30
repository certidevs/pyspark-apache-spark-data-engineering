import contextlib
import io

from pyspark.sql import functions as F

from sesgo_comun import sesion, tablas

UMBRAL = "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"


def juntas(df):
    df.collect()
    plan = io.StringIO()
    with contextlib.redirect_stdout(plan):
        df.explain()
    for linea in plan.getvalue().split("== Initial Plan ==")[0].splitlines():
        if "Join" in linea or "AQEShuffleRead" in linea:
            print(linea)


spark = sesion("sesgo-aqe")
facturas, clientes = tablas(spark)

for umbral in ["256MB", "10MB"]:
    spark.conf.set(UMBRAL, umbral)
    cruce = facturas.join(clientes, "cliente_id")
    print(f"Umbral en {umbral}:")
    juntas(cruce.agg(F.count("*"), F.max("referencia")))

print("Umbral en 10MB y un groupBy por cliente_id:")
juntas(facturas.join(clientes, "cliente_id").groupBy("cliente_id").count())
spark.stop()
