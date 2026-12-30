from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("variant-leer")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ev = spark.read.option("singleVariantColumn", "v").json("datos/eventos_web.jsonl")
ev.createOrReplaceTempView("eventos")

spark.sql("""
    SELECT
        v:tipo::string AS tipo,
        v:app::string AS app,
        v:lineas[0].producto_id::int AS primer_producto
    FROM eventos
    WHERE v:tipo::string = 'compra'
""").show(5, truncate=False)

print("Esquemas distintos en app:")
spark.sql("""
    SELECT schema_of_variant(v:app) AS forma_app, COUNT(*) AS filas
    FROM eventos
    GROUP BY forma_app
    ORDER BY filas DESC
""").show(truncate=False)
spark.stop()
