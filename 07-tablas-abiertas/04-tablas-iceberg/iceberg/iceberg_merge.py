from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

AQUI = Path(__file__).resolve().parent
spark = (
    SparkSession.builder.appName("iceberg-merge")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.brujula", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.brujula.type", "hadoop")
    .config("spark.sql.catalog.brujula.warehouse", str(AQUI / "almacen"))
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
pedidos = spark.read.csv(str(AQUI.parent / "datos/pedidos.csv"), header=True,
                         schema="pedido_id int, cliente_id int, fecha timestamp, canal string, estado string",
                         timestampFormat="yyyy-MM-dd HH:mm")
pedidos.createOrReplaceTempView("pedidos_csv")
cambio = pedidos.filter(F.col("pedido_id").isin(50001, 50002)).withColumn(
    "estado", F.when(F.col("estado") == "Entregado", "Devuelto").otherwise(F.col("estado")))
cambio.createOrReplaceTempView("cambios")
spark.sql("""
    MERGE INTO brujula.tienda.pedidos AS destino
    USING cambios AS origen
    ON destino.pedido_id = origen.pedido_id
    WHEN MATCHED THEN UPDATE SET estado = origen.estado
    WHEN NOT MATCHED THEN INSERT *
""")
print("Tras el MERGE:", spark.sql("SELECT count(*) AS n FROM brujula.tienda.pedidos").first()["n"], "pedidos")
print("Pedido 50001:", spark.sql(
    "SELECT estado FROM brujula.tienda.pedidos WHERE pedido_id = 50001").first()["estado"])
spark.sql("ALTER TABLE brujula.tienda.pedidos RENAME COLUMN canal TO canal_venta")
print("Columnas tras renombrar:", ", ".join(spark.table("brujula.tienda.pedidos").columns),
      "...", spark.sql("SELECT canal_venta FROM brujula.tienda.pedidos WHERE pedido_id = 50001").first()["canal_venta"])
primera = spark.sql("SELECT snapshot_id FROM brujula.tienda.pedidos.snapshots ORDER BY committed_at LIMIT 1").first()[0]
print("Snapshot inicial:", primera)
print("En la snapshot inicial, canal del pedido 50001:",
      spark.sql(f"SELECT canal FROM brujula.tienda.pedidos VERSION AS OF {primera} WHERE pedido_id = 50001").first()["canal"])
spark.stop()
