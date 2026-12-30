from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("structs-campos")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = (
    "cliente_id INT, nombre STRING, ciudad STRING, fecha_alta DATE, captacion STRING"
)
clientes = spark.read.csv("datos/clientes.csv", header=True, schema=esquema)
con_dir = clientes.orderBy("cliente_id").limit(3).select(
    "cliente_id",
    F.struct(
        F.col("ciudad"),
        F.lit("ES").alias("pais"),
        F.col("captacion").alias("origen"),
    ).alias("direccion"),
)

print("Esquema inicial:")
con_dir.show(truncate=False)

modificada = con_dir.withColumn(
    "direccion",
    F.col("direccion").withField("pais", F.lit("España")).dropFields("origen"),
)
print("Tras withField y dropFields:")
modificada.select("cliente_id", "direccion.ciudad", "direccion.pais").show()
print("Esquema de direccion:", modificada.schema["direccion"].dataType.simpleString())
spark.stop()
