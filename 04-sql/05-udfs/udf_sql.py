from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("udf-sql")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")



def codigo_valido(codigo: str) -> bool:
    _, numero, control = codigo.split("-")
    suma = sum(int(c) for c in numero)
    return (suma * 3 + len(numero)) % 10 == int(control)


spark.udf.register("codigo_valido", codigo_valido, "boolean")
spark.read.parquet("salida/etiquetas").createOrReplaceTempView("etiquetas")
spark.sql(
    "SELECT codigo FROM etiquetas WHERE NOT codigo_valido(codigo) "
    "ORDER BY pedido_id LIMIT 3"
).show()
spark.stop()
