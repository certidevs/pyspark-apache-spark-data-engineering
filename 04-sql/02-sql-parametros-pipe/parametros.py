from datetime import date

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("parametros")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ventas = spark.read.csv(
    "datos/ventas.csv", header=True,
    schema="pedido_id int, fecha date, ciudad string, canal string, "
    "categoria string, producto string, unidades int, "
    "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)",
)
ventas.createOrReplaceTempView("ventas")


def contar(ciudad, desde):
    consulta = (
        "SELECT count(*) AS n FROM ventas "
        "WHERE ciudad = :ciudad AND fecha >= :desde"
    )
    return spark.sql(consulta, args={"ciudad": ciudad, "desde": desde}).first()["n"]


print("A Coruña:", contar("A Coruña", date(2024, 1, 1)))
print("A Coruña desde 2025:", contar("A Coruña", date(2025, 1, 1)))
print("Texto malicioso:", contar("' OR '1'='1", date(2024, 1, 1)))
print("L'Hospitalet:", contar("L'Hospitalet", date(2024, 1, 1)))

web = spark.sql(
    "SELECT count(*) AS n FROM {t} WHERE canal = :canal",
    args={"canal": "Web"}, t=ventas,
)
print("Líneas de Web:", web.first()["n"])
spark.stop()
