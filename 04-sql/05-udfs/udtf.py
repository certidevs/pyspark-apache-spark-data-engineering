from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("udtf")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")



@F.udtf(returnType="codigo: string, valido: boolean")
class Revisar:
    def eval(self, lectura: str):
        for codigo in lectura.split(","):
            _, numero, control = codigo.split("-")
            suma = sum(int(c) for c in numero)
            yield codigo, (suma * 3 + len(numero)) % 10 == int(control)


spark.udtf.register("revisar", Revisar)
spark.sql("SELECT * FROM revisar('BRU-50001-3,BRU-50007-9')").show()
spark.stop()
