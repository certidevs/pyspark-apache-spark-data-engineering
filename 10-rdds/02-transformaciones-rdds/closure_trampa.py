from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("closure-trampa")
    .master("local[4]")
    .config("spark.sql.session.timeZone", "Europe/Madrid")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.log.level", "ERROR")
    .getOrCreate()
)
sc = spark.sparkContext

lineas = sc.textFile("datos/ventas.csv", minPartitions=4)
cabecera = lineas.first()
rdd = lineas.filter(lambda l: l != cabecera)
df = spark.read.csv("datos/ventas.csv", header=True)

contador = 0
def sumar_uno(linea):
    global contador
    contador += 1
    return linea

procesadas = rdd.map(sumar_uno).count()
print("Filas:", procesadas, "| contador en driver:", contador)

muestra_rdd = rdd.sample(withReplacement=False, fraction=0.1, seed=42).count()
muestra_df = df.sample(withReplacement=False, fraction=0.1, seed=42).count()
print("sample ~10% RDD:", muestra_rdd, "| DF:", muestra_df)

filas = rdd.map(lambda l: l.split(","))
u_rdd = filas.filter(lambda p: p[3] == "Web").union(filas.filter(lambda p: p[3] == "App"))
u_df = df.filter("canal = 'Web'").union(df.filter("canal = 'App'"))
print("union Web+App RDD:", u_rdd.count(), "| DF:", u_df.count())
spark.stop()
