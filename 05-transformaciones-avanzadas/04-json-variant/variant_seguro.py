from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("variant-seguro")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ev = spark.read.option("singleVariantColumn", "v").json("datos/eventos_web.jsonl")
ev.createOrReplaceTempView("eventos")

spark.sql("""
    SELECT
        COUNT(*) AS total,
        COUNT(try_variant_get(v, '$.app', 'double')) AS app_numero,
        SUM(CASE WHEN try_variant_get(v, '$.app', 'double') IS NULL
                 THEN 1 ELSE 0 END) AS app_nulo
    FROM eventos
""").show()

lineas = spark.sql("""
    SELECT
        v:evento_id::string AS evento_id,
        v:pedido_id::int AS pedido_id,
        linea.value:producto_id::int AS producto_id,
        linea.value:unidades::int AS unidades,
        try_variant_get(linea.value, '$.precio', 'decimal(10,2)') AS precio
    FROM eventos, LATERAL variant_explode_outer(v:lineas) AS linea
    WHERE v:tipo::string = 'compra'
""")
print("Lineas de compra:", lineas.count())
lineas.show(5, truncate=False)

ruta = "tablas/eventos_variant"
ev.write.mode("overwrite").parquet(ruta)
leido = spark.read.parquet(ruta)
print("Parquet:", leido.schema.simpleString(), "filas:", leido.count())
spark.stop()
