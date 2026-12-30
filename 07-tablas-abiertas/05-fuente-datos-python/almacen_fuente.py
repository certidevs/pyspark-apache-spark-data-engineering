import json
import time
import urllib.error
import urllib.request
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition

URL = "http://localhost:8765/existencias?pagina="


def pedir(pagina: int, intentos: int = 3) -> dict:
    for intento in range(1, intentos + 1):
        try:
            with urllib.request.urlopen(URL + str(pagina)) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as exc:
            if exc.code == 503 and intento < intentos:
                print(f"Página {pagina}: 503, reintento {intento} de {intentos - 1}")
                time.sleep(1)
                continue
            raise


class AlmacenSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "almacen"

    def schema(self) -> str:
        return "producto_id int, existencias int, actualizado timestamp"

    def reader(self, schema) -> "AlmacenReader":
        return AlmacenReader()


class AlmacenReader(DataSourceReader):
    def partitions(self):
        return [InputPartition(i) for i in range(pedir(1)["paginas"])]

    def read(self, partition):
        for producto in pedir(partition.value + 1)["productos"]:
            yield (producto["producto_id"], producto["existencias"],
                   datetime.fromisoformat(producto["actualizado"]))


spark = (
    SparkSession.builder.master("local[*,1]").appName("almacen-fuente")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
spark.dataSource.register(AlmacenSource)
existencias = spark.read.format("almacen").load()
print("Particiones de la lectura:", existencias.rdd.getNumPartitions())
print("Existencias leídas:", existencias.count())
productos = spark.read.csv("datos/productos.csv", header=True,
                           schema="producto_id int, producto string, categoria string, "
                                  "precio decimal(10,2), coste decimal(10,2)")
existencias.join(productos, "producto_id").select(
    "producto_id", "producto", "existencias", "precio").orderBy("producto_id").show(5, truncate=False)
spark.stop()
