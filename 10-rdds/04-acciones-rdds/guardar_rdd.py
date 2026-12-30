import os
import tempfile
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("guardar-rdd")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext
lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
resumen = (
    lineas.filter(lambda l: l != cabecera)
    .map(lambda l: l.split(","))
    .map(lambda p: f"{p[3]},{p[9]}")
)

with tempfile.TemporaryDirectory() as temporal:
    salida = os.path.join(temporal, "salida_ventas_rdd")
    resumen.saveAsTextFile(salida)
    print("Ficheros:", sorted(f for f in os.listdir(salida) if not f.startswith(".")))

    try:
        resumen.saveAsTextFile(salida)
    except Exception as error:
        tiene_java = hasattr(error, "java_exception")
        causa = error.java_exception.getMessage() if tiene_java else str(error)
        assert "already exists" in str(causa).lower()
        print("Segundo guardado fallo:", type(error).__name__)
        print("Causa: la carpeta de salida ya existe")
spark.stop()
