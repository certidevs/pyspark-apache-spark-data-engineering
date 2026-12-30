import shutil
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

spark = (
    configure_spark_with_delta_pip(
        SparkSession.builder.appName("delta-vacuum")
        .config("spark.sql.session.timeZone", "Europe/Madrid")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    ).getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
TABLA = str(Path("tablas/vacuum").resolve())
shutil.rmtree("tablas/vacuum", ignore_errors=True)
spark.createDataFrame([(1, "ana"), (2, "luis")], "id int, nombre string").write.format(
    "delta").mode("overwrite").save(TABLA)
DeltaTable.forPath(spark, TABLA).delete("id = 2")
spark.sql(
    f"ALTER TABLE delta.`{TABLA}` SET TBLPROPERTIES "
    "('delta.deletedFileRetentionDuration' = 'interval 0 days')"
)
print("antes:", len(list(Path(TABLA).glob("*.parquet"))), "ficheros Parquet")
DeltaTable.forPath(spark, TABLA).vacuum(0)
print("tras VACUUM:", len(list(Path(TABLA).glob("*.parquet"))), "ficheros Parquet")
try:
    print("VERSION AS OF 0:",
          spark.read.format("delta").option("versionAsOf", 0).load(TABLA).count(), "filas")
except Exception as exc:
    print("VERSION AS OF 0 tras VACUUM falla:", type(exc).__name__)
    print(" ", next((x for x in str(exc).splitlines()
                     if "DELTA_UNSUPPORTED_TIME_TRAVEL" in x),
                    str(exc).splitlines()[0])[:130])
spark.stop()
