from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("variant-inferido")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

inferido = spark.read.json("datos/eventos_web.jsonl")
inferido.groupBy("tipo").count().orderBy("tipo").show()
print("Tipo inferido de app:", inferido.schema["app"].dataType.simpleString())
precio = inferido.schema["lineas"].dataType.elementType["precio"].dataType
print("Tipo inferido de precio:", precio.simpleString())
spark.stop()
