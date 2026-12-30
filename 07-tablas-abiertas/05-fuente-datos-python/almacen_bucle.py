import json
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("almacen-bucle")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
filas = []
pagina = 1
while True:
    with urllib.request.urlopen(f"http://localhost:8765/existencias?pagina={pagina}") as resp:
        datos = json.load(resp)
    filas.extend(datos["productos"])
    print(f"Página {pagina} de {datos['paginas']}: {len(datos['productos'])} productos")
    if pagina >= datos["paginas"]:
        break
    pagina += 1
df = spark.createDataFrame(filas, "producto_id int, existencias int, actualizado string")
df = df.withColumn("actualizado", F.to_timestamp("actualizado"))
print("Existencias leídas:", df.count())
df.orderBy("producto_id").show(5, truncate=False)
spark.stop()
