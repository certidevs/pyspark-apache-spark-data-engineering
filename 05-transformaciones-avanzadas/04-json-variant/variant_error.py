from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("variant-error")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

ev = spark.read.option("singleVariantColumn", "v").json("datos/eventos_web.jsonl")
ev.createOrReplaceTempView("eventos")
spark.sql("SELECT v:app::double AS version FROM eventos").collect()
spark.stop()
