import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.getLogger("DataFrameQueryContextLogger").setLevel(logging.CRITICAL)
logging.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL)

PUERTO = os.environ.get("CONNECT_PUERTO", "15002")
spark = (
    SparkSession.builder.remote(f"sc://localhost:{PUERTO}")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .getOrCreate()
)
modo = sys.argv[1] if len(sys.argv) > 1 else "basico"


def error(texto, excepcion):
    mensaje = str(excepcion)
    codigos = (
        "NOT_IMPLEMENTED",
        "JVM_ATTRIBUTE_NOT_SUPPORTED",
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        "PATH_NOT_FOUND",
    )
    codigo = next((item for item in codigos if item in mensaje), None)
    if codigo is None:
        raise excepcion
    contexto = {
        "UNRESOLVED_COLUMN.WITH_SUGGESTION": "columna canal_eq, sugerencia canal",
        "PATH_NOT_FOUND": "solo_cliente.csv no existe en el servidor",
    }.get(codigo, "")
    detalle = f" ({contexto})" if contexto else ""
    print(f"{texto}: [{codigo}]{detalle}")


if modo == "basico":
    ventas = spark.read.csv(
        "datos/ventas.csv",
        header=True,
        schema=(
            "pedido_id int, fecha date, ciudad string, canal string, "
            "categoria string, producto string, unidades int, "
            "precio decimal(10,2), descuento decimal(4,2), importe decimal(10,2)"
        ),
    )
    print(f"Líneas leídas en el servidor: {ventas.count()}")
    ventas.groupBy("canal").agg(F.sum("importe").alias("total")).orderBy(
        F.desc("total")
    ).show(truncate=False)
elif modo == "rdd":
    df = spark.range(5)
    try:
        df.rdd
    except Exception as excepcion:
        error("df.rdd", excepcion)
    try:
        spark.sparkContext
    except Exception as excepcion:
        error("spark.sparkContext", excepcion)
elif modo == "columna":
    df = spark.createDataFrame([(1, "Web"), (2, "App")], ["id", "canal"])
    filtrado = df.filter(F.col("canal_eq") == "Web")
    print("Transformación creada sin ejecutar")
    try:
        filtrado.show()
    except Exception as excepcion:
        error("Error al usar la columna", excepcion)
elif modo == "vista":
    def crear_vista(numero):
        spark.range(numero).createOrReplaceTempView("pedidos_temp")
        return spark.table("pedidos_temp")

    df5 = crear_vista(5)
    print(f"Antes de reemplazar: {df5.count()}")
    crear_vista(2)
    print(f"Después de reemplazar: {df5.count()}")
elif modo == "fichero":
    try:
        spark.read.csv("solo_cliente.csv", header=True).count()
    except Exception as excepcion:
        error("Error al leer en el servidor", excepcion)

spark.stop()
