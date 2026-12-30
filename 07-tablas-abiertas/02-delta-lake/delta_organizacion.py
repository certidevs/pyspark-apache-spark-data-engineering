import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("delta-organizacion")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
    ).getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
ESQUEMA = (
    "pedido_id int, fecha date, ciudad string, canal string, categoria string, "
    "producto string, unidades int, precio decimal(10,2), descuento decimal(4,2), "
    "importe decimal(10,2)"
)
ventas = spark.read.csv("datos/ventas.csv", header=True, schema=ESQUEMA)
ventas.createOrReplaceTempView("ventas_csv")
shutil.rmtree("tablas/cluster", ignore_errors=True)
spark.sql(
    f"CREATE TABLE delta.`{Path('tablas/cluster').resolve()}` USING DELTA "
    "CLUSTER BY (fecha) AS SELECT * FROM ventas_csv"
)
print("Tabla con CLUSTER BY (fecha):",
      spark.sql(f"SELECT count(*) AS n FROM delta.`{Path('tablas/cluster').resolve()}`").first()["n"],
      "filas")
spark.sql(f"OPTIMIZE delta.`{Path('tablas/cluster').resolve()}`")
print("OPTIMIZE hecho")

shutil.rmtree("tablas/antigua", ignore_errors=True)
ventas.withColumns({"anio": F.year("fecha"), "mes": F.month("fecha")}).write.format(
    "delta").mode("overwrite").partitionBy("anio", "mes").save("tablas/antigua")
spark.sql(f"OPTIMIZE delta.`{Path('tablas/antigua').resolve()}` ZORDER BY (canal)")
print("OPTIMIZE ZORDER BY (canal) hecho")
spark.stop()
