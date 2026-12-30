from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("digito-sql")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

spark.sql("""
    CREATE TEMPORARY FUNCTION digito(numero INT) RETURNS INT
    RETURN (
        aggregate(
            transform(split(CAST(numero AS STRING), ''), c -> CAST(c AS INT)),
            0, (total, cifra) -> total + cifra
        ) * 3 + length(CAST(numero AS STRING))
    ) % 10
""")

spark.read.csv(
    "datos/ventas.csv", header=True, inferSchema=True
).createOrReplaceTempView("ventas")

spark.sql("""
    SELECT pedido_id, concat(
        'BRU-', pedido_id, '-',
        (digito(pedido_id) + IF(pedido_id % 7 = 0, 1, 0)) % 10
    ) AS codigo
    FROM (SELECT DISTINCT pedido_id FROM ventas)
""").write.mode("overwrite").parquet("salida/etiquetas")

spark.read.parquet("salida/etiquetas").createOrReplaceTempView("etiquetas")
spark.sql("""
    SELECT count(*) AS etiquetas, count_if(
        CAST(split_part(codigo, '-', 3) AS INT)
        = digito(CAST(split_part(codigo, '-', 2) AS INT))
    ) AS validas
    FROM etiquetas
""").show()
spark.stop()
