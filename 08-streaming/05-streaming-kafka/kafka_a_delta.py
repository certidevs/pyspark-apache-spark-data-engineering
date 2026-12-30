from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("kafka_a_delta")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_4.3_2.13:4.5.0,"
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
    )
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "evento_id STRING, pedido_id INT, cliente_id INT, "
    "fecha TIMESTAMP, canal STRING, total DECIMAL(10,2), _malformado STRING"
)
ruta = "tablas/pedidos"


def fusionar(lote: DataFrame, numero_lote: int):
    lote.persist()
    malos = lote.filter(
        F.col("pedido._malformado").isNotNull()
        | F.col("pedido.pedido_id").isNull()
    )
    malos.select("texto").write.mode("append").text("rechazados")
    buenos = (
        lote.filter(
            F.col("pedido._malformado").isNull()
            & F.col("pedido.pedido_id").isNotNull()
        )
        .select("pedido.*")
        .drop("_malformado")
        .dropDuplicates(["pedido_id"])
    )
    if DeltaTable.isDeltaTable(spark, ruta):
        (
            DeltaTable.forPath(spark, ruta)
            .alias("t")
            .merge(buenos.alias("s"), "t.pedido_id = s.pedido_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        buenos.write.format("delta").save(ruta)
    lote.unpersist()


mensajes = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "127.0.0.1:9092")
    .option("subscribe", "pedidos")
    .option("startingOffsets", "earliest")
    .load()
)
lotes = mensajes.select(
    F.col("value").cast("string").alias("texto"),
    F.from_json(
        F.col("value").cast("string"),
        esquema,
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_malformado"},
    ).alias("pedido"),
)
consulta = (
    lotes.writeStream.foreachBatch(fusionar)
    .trigger(availableNow=True)
    .option("checkpointLocation", "checkpoint/kafka_pedidos")
    .start()
)
consulta.awaitTermination()

leidas = sum(progreso["numInputRows"] for progreso in consulta.recentProgress)
print("Mensajes leídos:", leidas)
if DeltaTable.isDeltaTable(spark, ruta):
    print("Pedidos en la tabla:", spark.read.format("delta").load(ruta).count())
