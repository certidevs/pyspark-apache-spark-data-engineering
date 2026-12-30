"""Aplica cambios de estado de pedidos con MERGE de Delta.

    uv run python merge.py
"""
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = configure_spark_with_delta_pip(
    SparkSession.builder.appName("merge-pedidos")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

inicial = spark.createDataFrame(
    [(55099, "pendiente", 1), (53731, "pendiente", 1), (56120, "pendiente", 1)],
    "pedido_id INT, estado STRING, version INT",
)
inicial.write.format("delta").mode("overwrite").saveAsTable("pedidos_estados")

cambios = spark.createDataFrame(
    [
        (55099, "pagado", 2),
        (53731, "enviado", 2),
        (55099, "pendiente", 1),
        (56120, "cancelado", 2),
        (55999, "recibido", 1),
    ],
    "pedido_id INT, estado STRING, version INT",
)
ventana = Window.partitionBy("pedido_id").orderBy(F.desc("version"))
cambios = (
    cambios.withColumn("orden", F.row_number().over(ventana))
    .filter("orden = 1")
    .drop("orden")
)
cambios.createOrReplaceTempView("cambios_pedidos")
spark.sql(
    """
    MERGE INTO pedidos_estados AS destino
    USING cambios_pedidos AS origen
    ON destino.pedido_id = origen.pedido_id
    WHEN MATCHED AND origen.version > destino.version THEN
      UPDATE SET estado = origen.estado, version = origen.version
    WHEN NOT MATCHED THEN
      INSERT (pedido_id, estado, version)
      VALUES (origen.pedido_id, origen.estado, origen.version)
    """
)
print("Estado final de los pedidos de Brújula:")
spark.table("pedidos_estados").orderBy("pedido_id").show(truncate=False)
spark.stop()
