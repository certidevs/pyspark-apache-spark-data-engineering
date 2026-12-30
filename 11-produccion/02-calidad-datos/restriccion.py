import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

TABLA = f"brujula_controle_{os.getpid()}"
spark = configure_spark_with_delta_pip(
    SparkSession.builder.appName("restriccion-brujula")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
).getOrCreate()
spark.sparkContext.setLogLevel("FATAL")

try:
    spark.sql(f"DROP TABLE IF EXISTS {TABLA}")
    valido = spark.createDataFrame([(1, 1)], "pedido_id int, unidades int")
    valido.write.format("delta").mode("overwrite").saveAsTable(TABLA)
    spark.sql(
        f"ALTER TABLE {TABLA} "
        "ADD CONSTRAINT unidades_positivas CHECK (unidades > 0)"
    )
    print("Restricción añadida: unidades > 0")
    invalido = spark.createDataFrame([(2, 0)], "pedido_id int, unidades int")
    try:
        invalido.write.format("delta").mode("append").saveAsTable(TABLA)
    except Exception as error:
        if "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES" not in str(error):
            raise
        codigo = "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"
        print(f"Código Delta: {codigo}")
        print("Valor rechazado: unidades = 0")
    else:
        raise RuntimeError("Delta aceptó una fila que viola CHECK")
    spark.sql(f"ALTER TABLE {TABLA} DROP CONSTRAINT unidades_positivas")
    spark.sql(f"DROP TABLE IF EXISTS {TABLA}")
finally:
    spark.stop()
