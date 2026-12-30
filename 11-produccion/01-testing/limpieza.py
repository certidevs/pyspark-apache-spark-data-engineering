from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def limpiar_exportacion(entrada: DataFrame, productos: DataFrame) -> DataFrame:
    normalizada = (
        entrada.dropDuplicates()
        .select(
            F.col("`Nº Pedido`").cast("int").alias("pedido_id"),
            F.coalesce(
                F.try_to_date(F.col("`Fecha `"), "dd/MM/yyyy"),
                F.try_to_date(F.col("`Fecha `"), "yyyy-MM-dd"),
            ).alias("fecha"),
            F.initcap(F.trim(F.col("Ciudad"))).alias("ciudad"),
            F.col("canal"),
            F.nullif(F.col("Categoría"), F.lit("N/D")).alias("categoria_raw"),
            F.col("Producto").alias("producto"),
            F.col("`Uds.`").alias("unidades_raw"),
            F.col("`Uds.`").try_cast("int").alias("unidades"),
            F.regexp_replace(
                F.regexp_replace(F.col("`Importe (EUR)`"), r"\s*€", ""), ",", "."
            ).try_cast("decimal(10,2)").alias("importe"),
        )
        .join(productos.select("producto", "categoria_cat"), "producto", "left")
        .withColumn(
            "categoria", F.coalesce("categoria_raw", "categoria_cat")
        )
        .drop("categoria_raw", "categoria_cat")
        .dropDuplicates(["pedido_id", "producto"])
        .select(
            "pedido_id", "fecha", "ciudad", "canal", "categoria", "producto",
            "unidades_raw", "unidades", "importe",
        )
    )
    return normalizada.withColumn(
        "motivo",
        F.when(F.col("unidades").isNull(), "unidades no numéricas")
        .when(F.col("unidades") <= 0, "unidades <= 0")
        .when(F.col("unidades") > 100, "unidades sospechosas (>100)"),
    )
