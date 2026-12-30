import shutil
from pathlib import Path

from pyspark.sql import SparkSession

AQUI = Path(__file__).resolve().parent
spark = (
    SparkSession.builder.appName("iceberg-pedidos")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.brujula", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.brujula.type", "hadoop")
    .config("spark.sql.catalog.brujula.warehouse", str(AQUI / "almacen"))
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
shutil.rmtree(AQUI / "almacen", ignore_errors=True)
pedidos = spark.read.csv(str(AQUI.parent / "datos/pedidos.csv"), header=True,
                         schema="pedido_id int, cliente_id int, fecha timestamp, canal string, estado string",
                         timestampFormat="yyyy-MM-dd HH:mm")
pedidos.createOrReplaceTempView("pedidos_csv")
spark.sql("CREATE TABLE brujula.tienda.pedidos USING iceberg "
          "PARTITIONED BY (month(fecha)) AS SELECT * FROM pedidos_csv")
print("Pedidos:", spark.sql("SELECT count(*) AS n FROM brujula.tienda.pedidos").first()["n"])
print("Desde 2025:", spark.sql(
    "SELECT count(*) AS n FROM brujula.tienda.pedidos WHERE fecha >= '2025-01-01'").first()["n"])
print("Ficheros de datos:", spark.sql(
    "SELECT count(*) AS n FROM brujula.tienda.pedidos.files").first()["n"])
spark.sql("SELECT snapshot_id, committed_at FROM brujula.tienda.pedidos.snapshots").show(truncate=False)
spark.stop()
