from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("fallo")
spark = spark.config("spark.sql.session.timeZone", "Europe/Madrid").getOrCreate()

filas = [("Ana", 30), ("Luis", "veinticinco")]
try:
    spark.createDataFrame(filas, "nombre string, edad int").collect()
except Exception as error:
    print(type(error).__name__, f"[{error.getErrorClass()}]")
    for nombre, valor in error.getMessageParameters().items():
        if nombre == "field_name":
            valor = valor.removeprefix("field ")
        print(f"{nombre}: {valor}")
