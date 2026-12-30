from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

spark = (
    SparkSession.builder.appName("fusion")
    .config("spark.jars.packages", "io.delta:delta-spark_4.3_2.13:4.5.0")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ruta = "tablas/pedidos"


def fusionar(lote: DataFrame, numero_lote: int):
    lote = lote.dropDuplicates(["pedido_id"])
    if not DeltaTable.isDeltaTable(spark, ruta):
        lote.write.format("delta").save(ruta)
        return
    (
        DeltaTable.forPath(spark, ruta).alias("t")
        .merge(lote.alias("s"), "t.pedido_id = s.pedido_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


esquema = "evento_id STRING, pedido_id INT, canal STRING, total DECIMAL(10,2)"
avisos = spark.readStream.schema(esquema).json("llegada/pedidos")

consulta = (
    avisos.writeStream.foreachBatch(fusionar)
    .trigger(availableNow=True)
    .option("checkpointLocation", "checkpoint/fusion")
    .start()
)
consulta.awaitTermination()

print("Avisos leídos:", spark.read.schema(esquema).json("llegada/pedidos").count())
print("Pedidos en la tabla:", spark.read.format("delta").load(ruta).count())
