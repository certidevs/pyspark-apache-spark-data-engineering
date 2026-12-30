from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import BooleanType

spark = (
    SparkSession.builder.appName("udf-filtro")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

pedidos = spark.read.csv(
    "datos/pedidos.csv", header=True,
    schema="pedido_id int, cliente_id int, fecha timestamp, "
    "canal string, estado string",
)


@F.udf(returnType=BooleanType())
def es_web(canal):
    return canal == "Web"


print("=== Filtro nativo ===")
pedidos.filter("canal = 'Web'").explain()
print("=== Filtro con UDF ===")
pedidos.filter(es_web("canal")).explain()
spark.stop()
