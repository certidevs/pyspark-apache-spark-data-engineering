from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("brujula-sesion")
    .master("local[2]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.executor.memory", "2g")
    .config("spark.local.dir", "/tmp/brujula-spark-temp")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("version:", spark.version)
print("timeZone:", spark.conf.get("spark.sql.session.timeZone"))
print("shuffle.partitions inicial:", spark.conf.get("spark.sql.shuffle.partitions"))
print("executor.memory al arrancar:", spark.conf.get("spark.executor.memory"))
# Prueba deliberada: esta opción debe fijarse al crear la sesión.
clave_estatica = "spark.executor.memory"
try:
    spark.conf.set(clave_estatica, "4g")
except Exception as error:
    print("cambio executor.memory:", error.getCondition())
spark.conf.set("spark.sql.shuffle.partitions", "4")
print("shuffle.partitions tras set:", spark.conf.get("spark.sql.shuffle.partitions"))
spark.conf.set("spark.local.dir", "/tmp/otro-spark-temp")
print("local.dir en spark.conf:", spark.conf.get("spark.local.dir"))
print("local.dir del contexto:", spark.sparkContext.getConf().get("spark.local.dir"))
spark.stop()
