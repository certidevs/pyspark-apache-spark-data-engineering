from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("reuso-acumulador")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

def probar(usar_cache):
    cuenta = sc.accumulator(0)

    def contar(linea):
        cuenta.add(1)
        return linea

    base = sc.textFile("datos/ventas.csv", minPartitions=4).map(contar)
    if usar_cache:
        base.cache()
    res = (
        base.count(),
        base.filter(lambda l: "Web" in l).count(),
        base.filter(lambda l: "App" in l).count(),
    )
    if usar_cache:
        base.unpersist()
    return res, cuenta.value

res_sin, ev_sin = probar(False)
res_con, ev_con = probar(True)
print("Sin cache -> calculos:", ev_sin, "resultados:", res_sin)
print("Con cache -> calculos:", ev_con, "resultados:", res_con)
spark.stop()
