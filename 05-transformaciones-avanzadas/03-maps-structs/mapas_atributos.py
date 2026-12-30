from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("mapas-atributos")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "producto_id INT, producto STRING, categoria STRING, "
    "precio DECIMAL(10,2), coste DECIMAL(10,2)"
)
prods = spark.read.csv("datos/productos.csv", header=True, schema=esquema)
con_mapa = prods.filter(F.col("producto_id").isin(101, 129, 131)).select(
    "producto",
    F.when(
        F.col("categoria") == "Calzado",
        F.create_map(F.lit("suela"), F.lit("Vibram"), F.lit("impermeable"), F.lit("si")),
    )
    .when(
        F.col("categoria") == "Electrónica",
        F.create_map(F.lit("bateria"), F.lit("USB-C")),
    )
    .otherwise(F.create_map(F.lit("material"), F.lit("Aluminio")))
    .alias("atributos"),
)

con_mapa.orderBy("producto").show(truncate=False)
con_mapa.orderBy("producto").select(
    "producto",
    F.col("atributos")["bateria"].alias("con_corchetes"),
    F.try_element_at("atributos", F.lit("bateria")).alias("con_try"),
    F.map_contains_key("atributos", "bateria").alias("existe"),
).show(truncate=False)

con_mapa.filter(F.col("producto") == "Botas Aneto").select(
    "producto", F.explode("atributos").alias("clave", "valor")
).show(truncate=False)
spark.stop()
