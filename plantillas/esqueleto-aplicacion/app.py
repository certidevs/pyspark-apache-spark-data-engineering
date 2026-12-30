"""Esqueleto de una aplicación ETL con PySpark: lee un CSV, lo limpia y lo guarda en Parquet.

Cambia `COLUMNAS` y `limpiar` por las de tus datos. La entrada y la salida se
indican con dos variables de entorno:

    ENTRADA=datos/ventas.csv SALIDA=salida/aplicacion uv run python app.py
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

COLUMNAS = ["pedido_id", "fecha", "canal", "importe"]


def leer(spark, entrada):
    """Lee todo como texto y se queda con las columnas que usa la aplicación, por su nombre."""
    df = spark.read.option("header", True).csv(entrada)
    faltan = [columna for columna in COLUMNAS if columna not in df.columns]
    if faltan:
        raise ValueError(f"Faltan columnas en {entrada}: {', '.join(faltan)}")
    return df.select(COLUMNAS)


def limpiar(df):
    """Convierte cada columna a su tipo y descarta las filas sin pedido, fecha o importe válidos."""
    fecha = F.coalesce(
        F.try_to_date(F.col("fecha"), "dd/MM/yyyy"),
        F.try_to_date(F.col("fecha"), "yyyy-MM-dd"),
    )
    importe = F.regexp_replace(F.col("importe"), r"[^0-9,.-]", "")
    importe = F.regexp_replace(importe, ",", ".").try_cast("decimal(10,2)")
    return df.select(
        F.col("pedido_id").try_cast("int").alias("pedido_id"),
        fecha.alias("fecha"),
        F.trim(F.col("canal")).alias("canal"),
        importe.alias("importe"),
    ).dropna(subset=["pedido_id", "fecha", "importe"])


def crear_sesion():
    return (
        SparkSession.builder.appName("esqueleto-aplicacion")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def main() -> None:
    entrada = os.environ.get("ENTRADA", "datos/ventas.csv")
    salida = os.environ.get("SALIDA", "salida/aplicacion")
    spark = crear_sesion()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = leer(spark, entrada)
        limpiar(df).write.mode("overwrite").parquet(salida)
        leidas, guardadas = df.count(), spark.read.parquet(salida).count()
        print(f"Filas leídas: {leidas} | guardadas: {guardadas} | descartadas: {leidas - guardadas}")
        print(f"Escrito en {salida}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
