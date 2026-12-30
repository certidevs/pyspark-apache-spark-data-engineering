from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def sesion(nombre):
    spark = (
        SparkSession.builder.appName(nombre)
        .master("local[4]")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def tablas(spark):
    # Ocho de cada diez facturas son del cliente 0
    facturas = spark.range(3_000_000).select(
        F.col("id"),
        F.when(F.col("id") % 5 == 0, F.col("id") % 200)
        .otherwise(F.lit(0))
        .alias("cliente_id"),
        F.sha2(F.col("id").cast("string"), 256).alias("referencia"),
    )
    clientes = spark.range(200).select(
        F.col("id").alias("cliente_id"),
        F.concat(F.lit("cliente-"), F.col("id")).alias("nombre"),
    )
    return facturas, clientes


def por_particion(df):
    particion = F.spark_partition_id().alias("particion")
    df.groupBy(particion).count().orderBy("particion").show()
