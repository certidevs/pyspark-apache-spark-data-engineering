from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

ESQUEMA = StructType(
    [
        StructField("Nº Pedido", StringType()),
        StructField("Fecha ", StringType()),
        StructField("Ciudad", StringType()),
        StructField("canal", StringType()),
        StructField("Categoría", StringType()),
        StructField("Producto", StringType()),
        StructField("Uds.", StringType()),
        StructField("Precio", StringType()),
        StructField("Dto", StringType()),
        StructField("Importe (EUR)", StringType()),
    ]
)


@dp.table
def exportacion() -> DataFrame:
    return (
        spark.readStream.schema(ESQUEMA)
        .option("header", True)
        .option("sep", ";")
        .csv("entrada")
    )


@dp.materialized_view
def pedidos_limpios() -> DataFrame:
    importe = F.regexp_replace(F.col("Importe (EUR)"), r"[^0-9,-]", "")
    return (
        spark.table("exportacion")
        .dropDuplicates()
        .select(
            F.col("`Nº Pedido`").try_cast("int").alias("pedido_id"),
            F.coalesce(
                F.try_to_date(F.col("`Fecha `"), "dd/MM/yyyy"),
                F.try_to_date(F.col("`Fecha `"), "yyyy-MM-dd"),
            ).alias("fecha"),
            F.initcap(F.trim(F.col("Ciudad"))).alias("ciudad"),
            F.col("canal"),
            F.col("Producto").alias("producto"),
            F.col("`Uds.`").try_cast("int").alias("unidades"),
            F.regexp_replace(importe, ",", ".")
            .try_cast("decimal(10,2)")
            .alias("importe"),
        )
        .filter(
            F.col("pedido_id").isNotNull()
            & F.col("fecha").isNotNull()
            & F.col("unidades").isNotNull()
            & F.col("unidades").between(1, 100)
            & F.col("importe").isNotNull()
        )
    )


@dp.materialized_view
def ventas_mensuales() -> DataFrame:
    return (
        spark.table("pedidos_limpios")
        .withColumn("mes", F.date_format("fecha", "yyyy-MM"))
        .groupBy("mes", "canal")
        .agg(F.sum("importe").alias("total_euros"))
        .orderBy("mes", "canal")
    )
